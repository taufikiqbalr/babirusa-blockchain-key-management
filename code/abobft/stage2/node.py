"""One-key, one-journal asyncio TCP replica process for stage two.

Run ``python -m abobft.stage2.node --help``. The CLI reads exactly one private
key file. Its configuration contains pinned *public* admission keys, never a
map of private keys. Public deterministic fixture keys are acceptable only for
declared development runs and are unsuitable for deployment.

This localhost research management RPC is not a production authentication or
authorization boundary. Consensus and imported histories remain independently
verified by the voting core and deterministic application adapter.

The configured timeout is fixed and transport retries are finite. Durable
outbound messages are retransmitted on process restart, not continuously after
retry exhaustion. Accordingly this executor does not establish liveness for
arbitrary unknown post-synchrony delays or long temporary partitions.
"""
from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import os
from pathlib import Path
import signal
import sqlite3
import sys
import time

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from abobft.common import Configuration, ProtocolRejected, canonical
from .tcp import AsyncPeerTransport, rpc_call


def load_own_private_key(path, expected_public: str) -> Ed25519PrivateKey:
    """Read a single raw-hex or PEM Ed25519 key and verify its pinned identity."""
    raw = Path(path).read_bytes()
    try:
        if raw.startswith(b"-----BEGIN"):
            key = serialization.load_pem_private_key(raw, password=None)
            if not isinstance(key, Ed25519PrivateKey):
                raise ValueError("private key is not Ed25519")
        else:
            key = Ed25519PrivateKey.from_private_bytes(bytes.fromhex(raw.decode().strip()))
    except (ValueError, UnicodeError, TypeError) as exc:
        raise ProtocolRejected("invalid own-node private-key file") from exc
    public = key.public_key().public_bytes(serialization.Encoding.Raw,
                                          serialization.PublicFormat.Raw).hex()
    if public != expected_public:
        raise ProtocolRejected("private key does not match the pinned node identity")
    return key


class ProofJournal:
    """Verified dependency batches ordered against the durable own-chain prefix.

    A batch accepted at own sequence k is restored before replaying order k+1.
    This preserves cross-chain dependency ordering without trusting snapshots.
    The voting core's ``before_replay`` hook supplies that exact interleaving.
    """
    def __init__(self, path, genesis_by_chain, initial_states):
        if str(path) != ":memory:":
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.connection = sqlite3.connect(str(path), timeout=30)
        self.connection.execute("PRAGMA journal_mode=WAL")
        self.connection.execute("PRAGMA synchronous=FULL")
        self.connection.execute("CREATE TABLE IF NOT EXISTS stage2_proof_events "
            "(id INTEGER PRIMARY KEY AUTOINCREMENT, own_sequence INTEGER NOT NULL, records TEXT NOT NULL)")
        self.connection.execute("CREATE TABLE IF NOT EXISTS stage2_attestations "
            "(id INTEGER PRIMARY KEY AUTOINCREMENT, purpose TEXT NOT NULL, body TEXT NOT NULL, "
            "vote TEXT NOT NULL, own_sequence INTEGER NOT NULL)")
        self.connection.commit()
        self.genesis_by_chain = genesis_by_chain
        self.initial_states = initial_states
        self._restore_rows = self.connection.execute(
            "SELECT own_sequence,records FROM stage2_proof_events ORDER BY id").fetchall()
        self._restored = 0

    def before_replay(self, adapter):
        while self._restored < len(self._restore_rows):
            sequence, encoded = self._restore_rows[self._restored]
            if sequence > adapter.sequence:
                break
            adapter.install_proof_orders(json.loads(encoded),
                self.genesis_by_chain, self.initial_states)
            self._restored += 1

    def finish_replay(self):
        if self._restored != len(self._restore_rows):
            raise ProtocolRejected("dependency journal requires an unavailable own-chain prefix")
        self._restore_rows = []

    def append(self, sequence, records):
        # Called only after complete atomic verification under the runtime lock.
        with self.connection:
            self.connection.execute("INSERT INTO stage2_proof_events(own_sequence,records) VALUES(?,?)",
                                    (sequence, canonical(records).decode()))

    def append_attestation(self, purpose, body, vote, own_sequence):
        """Commit a public own-node attestation before acknowledging its RPC."""
        if purpose not in {"READY", "CHECKPOINT"}:
            raise ProtocolRejected("unsupported durable attestation purpose")
        with self.connection:
            self.connection.execute("INSERT INTO stage2_attestations(purpose,body,vote,own_sequence) "
                "VALUES(?,?,?,?)", (purpose, canonical(body).decode(),
                                   canonical(vote).decode(), own_sequence))

    def close(self):
        self.connection.close()


class NodeRuntime:
    def __init__(self, node_id, private_key, replica, adapter, addresses, *,
                 timeout_seconds=0.5, transport_options=None, proof_journal=None):
        if not 0.02 <= timeout_seconds <= 60:
            raise ValueError("timeout_seconds must be between 0.02 and 60")
        self.node_id, self.private_key = node_id, private_key
        self.replica, self.adapter = replica, adapter
        self.timeout_seconds = timeout_seconds
        self.proof_journal = proof_journal
        self.lock = asyncio.Lock()
        self.stop_event = asyncio.Event()
        self.fatal_error = None
        self.started_at = time.monotonic()
        self.timeout_count = 0
        self._progress = None
        self._deadline = time.monotonic() + timeout_seconds
        self._timer_task = None
        self.transport = AsyncPeerTransport(node_id, addresses, self.dispatch,
                                            **(transport_options or {}))

    def _observe_progress(self):
        state = self.replica.status()
        progress = tuple(state.get(k) for k in
                         ("configuration", "sequence", "view", "prepared", "order_locked"))
        if progress != self._progress:
            self._progress = progress
            self._deadline = time.monotonic() + self.timeout_seconds
        return state

    def _core_call(self, method, *args):
        """A failed durability operation must stop this signing process."""
        try:
            return method(*args)
        except (sqlite3.Error, OSError) as exc:
            self.fatal_error = type(exc).__name__
            self.stop_event.set()
            raise ProtocolRejected("voting storage failed; node stopping") from exc

    def _record_attestation(self, purpose, body, vote):
        if self.proof_journal is not None:
            # CLI runtimes always have this journal. Minimal in-process test
            # runtimes may omit it; they are not deployment evidence.
            self._core_call(self.proof_journal.append_attestation,
                            purpose, body, vote, self.adapter.sequence)
        return {"body": body, "vote": vote}

    async def start(self):
        await self.transport.start()
        # Replay only independently authenticated output already persisted before
        # a previous crash. Repeated historical envelopes are checked by the core.
        for recipient, message in self.replica.store.outbound():
            if not self.transport.enqueue(recipient, message):
                await self.transport.drain(timeout=60)
                if not self.transport.enqueue(recipient, message):
                    raise RuntimeError("cannot restore durable outbound traffic")
        self._observe_progress()
        self._timer_task = asyncio.create_task(self._timer())

    async def _timer(self):
        while not self.stop_event.is_set():
            await asyncio.sleep(min(self.timeout_seconds / 5, 0.1))
            async with self.lock:
                state = self._observe_progress()
                if state.get("pending") and time.monotonic() >= self._deadline:
                    self.transport.send_many(self._core_call(self.replica.timeout))
                    self.timeout_count += 1
                    self._observe_progress()
                    self._deadline = time.monotonic() + self.timeout_seconds

    async def dispatch(self, request):
        if self.fatal_error is not None:
            raise ProtocolRejected("node stopped after a durable-storage failure")
        operation = request.get("op")
        # Peer I/O is outside the lock so catch-up cannot block vote reception.
        if operation == "sync":
            source = request.get("source")
            if source not in self.transport.addresses or source == self.node_id:
                raise ProtocolRejected("sync requires another configured peer")
            records = await rpc_call(self.transport.addresses[source], {"op": "history"},
                timeout=self.transport.request_timeout,
                max_frame_bytes=self.transport.max_frame_bytes)
            async with self.lock:
                self.transport.send_many(self._core_call(self.replica.sync_certificates, records))
                self._observe_progress()
                return self.replica.status()
        async with self.lock:
            if operation == "message":
                outbound = self._core_call(self.replica.receive, request["message"])
                self.transport.send_many(outbound)
                self._observe_progress()
                return {"received": True}
            if operation == "submit":
                self.transport.send_many(self._core_call(self.replica.propose, request["command"]))
                self._observe_progress()
                return self.replica.status()
            if operation == "status":
                return {**self.replica.status(), "phase": self.adapter.machine.phase,
                    "application_height": self.adapter.machine.application_height,
                    "transport": self.transport.status(),
                    "runtime": {"pid": os.getpid(), "timeouts": self.timeout_count,
                                "uptime_seconds": time.monotonic() - self.started_at,
                                "own_private_key_count": 1}}
            if operation == "history":
                return self.replica.history()
            if operation == "snapshot":
                return self.adapter.export_state()
            if operation == "ready":
                # READY follows independently checked and persisted ORDERs, and
                # binds precisely the reconstructed PREPARE boundary.
                self._core_call(self.replica.persist_observer_state)
                body = self.adapter.machine.ready_content()
                vote = self.adapter.ready_vote(self.node_id, self.private_key)
                return self._record_attestation("READY", body, vote)
            if operation == "checkpoint_vote":
                self._core_call(self.replica.persist_observer_state)
                body = request["body"]
                vote = self.adapter.checkpoint_vote(body, self.node_id, self.private_key)
                return self._record_attestation("CHECKPOINT", body, vote)
            if operation == "dependency_proofs":
                if self.proof_journal is None:
                    raise ProtocolRejected("dependency proofs are not configured")
                records = request["records"]
                self.adapter.install_proof_orders(records,
                    self.proof_journal.genesis_by_chain, self.proof_journal.initial_states)
                try:
                    self.proof_journal.append(self.adapter.sequence, records)
                except (sqlite3.Error, OSError) as exc:
                    # An applied-but-not-durable dependency may never authorize
                    # another vote. Stop instead of continuing with volatile data.
                    self.fatal_error = type(exc).__name__
                    self.stop_event.set()
                    raise ProtocolRejected("dependency proof storage failed; node stopping") from exc
                return {"installed_records": len(records),
                        "own_sequence": self.adapter.sequence}
            if operation == "stop":
                asyncio.get_running_loop().call_later(0.05, self.stop_event.set)
                return {"stopping": True}
            raise ProtocolRejected("unsupported RPC operation")

    async def close(self):
        self.stop_event.set()
        if self._timer_task is not None:
            self._timer_task.cancel()
            await asyncio.gather(self._timer_task, return_exceptions=True)
        await self.transport.close()
        self.replica.store.close()
        if self.proof_journal is not None:
            self.proof_journal.close()


def build_runtime(config, node_id, private_key_path, db_path):
    from .application import Stage2Adapter
    from .voting import Replica
    if not isinstance(config, dict):
        raise ProtocolRejected("node configuration must be an object")
    registry = config["registry"]
    if node_id not in registry:
        raise ProtocolRejected("node is absent from the pinned admission registry")
    key = load_own_private_key(private_key_path, registry[node_id])
    genesis = Configuration.from_dict(config["genesis"])
    adapter = Stage2Adapter(genesis, registry, config.get("initial_state"),
                           ledger=config.get("ledger", False), parents=config.get("parents"),
                           admitted_nodes=tuple(config["addresses"]))
    journal = ProofJournal(db_path, config.get("genesis_by_chain", {}),
                           config.get("initial_states", {}))
    try:
        replica = Replica(node_id, key, registry, adapter, db_path,
                          before_replay=journal.before_replay,
                          participants=tuple(config["addresses"]))
        journal.finish_replay()
    except Exception:
        journal.close()
        raise
    return NodeRuntime(node_id, key, replica, adapter, config["addresses"],
        timeout_seconds=config.get("timeout_seconds", 0.5),
        transport_options=config.get("transport", {}), proof_journal=journal)


async def run_node(config_path, node_id, private_key_path, db_path):
    config = json.loads(Path(config_path).read_text())
    runtime = build_runtime(config, node_id, private_key_path, db_path)
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, runtime.stop_event.set)
    try:
        await runtime.start()
        print(json.dumps({"ready": True, "node": node_id,
                          "pid": os.getpid(), "endpoint": runtime.transport.endpoint}), flush=True)
        await runtime.stop_event.wait()
        if runtime.fatal_error is not None:
            raise RuntimeError("node stopped after durable-storage failure")
    finally:
        await runtime.close()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--node-id", required=True)
    parser.add_argument("--private-key", required=True, type=Path)
    parser.add_argument("--db", required=True, type=Path)
    args = parser.parse_args(argv)
    asyncio.run(run_node(args.config, args.node_id, args.private_key, args.db))


if __name__ == "__main__":
    main()
