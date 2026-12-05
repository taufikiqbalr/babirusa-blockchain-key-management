"""Autonomous, recoverable delivery of certified hierarchy obligations.

The replicated ``ContinuityLedger`` is the authority for owed work.  The small
SQLite table below records retry scheduling only; deleting it cannot discharge
an operation or lose an obligation.  A TCP reply never acknowledges a checkpoint:
only a verified parent APPLY, followed by a source APPLY, can do that.

This service deliberately does not manufacture any quorum.  CHECKPOINT votes
are requested from individual processes, and every returned signature is checked.
Production admission/authenticated management, compact history proofs and an
unbounded-workload throughput claim remain outside this correctness prototype.
"""
from __future__ import annotations

import asyncio
from collections import Counter
import inspect
import json
import sqlite3
import time

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from ..common import Certificate, ProtocolRejected, Vote, canonical, signature_message, verify_certificate
from ..continuity import ContinuityLedger, checkpoint_content
from ..stage2.tcp import RPCRejected


async def _resolved(value):
    return await value if inspect.isawaitable(value) else value


class RelayService:
    """Periodic checkpoint creation, durable export and parent receipt recovery.

    Runtime supplies ``lock``, ``adapter``, ``replica``, ``node_id``,
    ``proof_journal.connection`` and asynchronous ``call_peer``,
    ``submit_intent`` and ``install_evidence`` methods. ``evidence_records``
    returns dependency-ordered public ORDER records. Logical intents must be
    durably queued and built against the *current* application state by runtime;
    this class never submits a previously captured full-state replacement.
    """

    def __init__(self, runtime, config=None, *, clock=time.time):
        self.runtime = runtime
        self.config = dict(config or {})
        settings = self.config.get("stage3", self.config.get("stage3_settings", {}))
        self.interval = float(settings.get("relay_interval_seconds", 0.1))
        self.retry_min = float(settings.get("relay_retry_min_seconds", 0.1))
        self.retry_max = float(settings.get("relay_retry_max_seconds", 2.0))
        self.max_outstanding = settings.get("relay_max_outstanding", 8)
        self.proof_on_demand = settings.get("relay_proof_on_demand", True)
        self.initial_full_proof = settings.get("relay_initial_full_proof", False)
        self.receipt_proof_on_demand = settings.get("relay_receipt_proof_on_demand", False)
        if (not 0.01 <= self.interval <= 60 or not 0.01 <= self.retry_min <= self.retry_max <= 60
                or type(self.max_outstanding) is not int or not 1 <= self.max_outstanding <= 1024
                or type(self.proof_on_demand) is not bool or type(self.initial_full_proof) is not bool
                or type(self.receipt_proof_on_demand) is not bool):
            raise ValueError("invalid autonomous relay bounds")
        self.clock = clock
        self.parents = dict(self.config.get("parents", runtime.adapter.parents))
        self.chain_addresses = self.config.get("chain_addresses", self.config.get("addresses_by_chain", {}))
        self.chain_nodes = {chain: tuple(sorted(addresses)) for chain, addresses in self.chain_addresses.items()}
        for node, chain in self.config.get("node_chains", {}).items():
            self.chain_nodes[chain] = tuple(sorted(set(self.chain_nodes.get(chain, ())) | {node}))
        for chain, genesis in self.config.get("genesis_by_chain", {}).items():
            self.chain_nodes.setdefault(chain, tuple(genesis["members"]))
        self.chain = runtime.adapter.active.chain
        self.parent = self.parents.get(self.chain)
        self.connection = runtime.proof_journal.connection
        self.connection.execute("CREATE TABLE IF NOT EXISTS stage3_relay_retry "
            "(checkpoint TEXT PRIMARY KEY, attempts INTEGER NOT NULL, next_retry REAL NOT NULL, "
            "last_error TEXT NOT NULL, turn INTEGER NOT NULL)")
        self.connection.execute("CREATE TABLE IF NOT EXISTS stage3_relay_control "
            "(id INTEGER PRIMARY KEY CHECK(id=1),enabled INTEGER NOT NULL CHECK(enabled IN (0,1)))")
        self.connection.execute("INSERT OR IGNORE INTO stage3_relay_control(id,enabled) VALUES(1,1)")
        self.connection.commit()
        self.paused = not bool(self.connection.execute(
            "SELECT enabled FROM stage3_relay_control WHERE id=1").fetchone()[0])
        self.counters = Counter()
        self._task = None
        self._tick_lock = asyncio.Lock()
        self._last_error = ""

    def _ledger(self):
        return ContinuityLedger(self.chain, self.runtime.adapter.machine.application_state)

    def _record_retries(self, pending):
        """Reconstruct missing retry rows; prune only already discharged debt."""
        with self.connection:
            self.connection.executemany("INSERT OR IGNORE INTO stage3_relay_retry "
                "(checkpoint,attempts,next_retry,last_error,turn) VALUES(?,0,0,'',0)",
                ((identity,) for identity in pending))
            for (identity,) in self.connection.execute("SELECT checkpoint FROM stage3_relay_retry").fetchall():
                if identity not in pending:
                    self.connection.execute("DELETE FROM stage3_relay_retry WHERE checkpoint=?", (identity,))

    def _retry_result(self, identity, error):
        row = self.connection.execute("SELECT attempts FROM stage3_relay_retry WHERE checkpoint=?", (identity,)).fetchone()
        if row is None:
            return
        attempts = row[0] + 1
        delay = min(self.retry_min * (2 ** min(attempts - 1, 16)), self.retry_max)
        turn = self.connection.execute("SELECT COALESCE(MAX(turn),0)+1 FROM stage3_relay_retry").fetchone()[0]
        with self.connection:
            self.connection.execute("UPDATE stage3_relay_retry SET attempts=?,next_retry=?,last_error=?,turn=? "
                "WHERE checkpoint=?", (attempts, self.clock() + delay, str(error)[:512], turn, identity))

    def _parent_nodes(self):
        history = self.runtime.adapter.proofs.get(self.parent)
        active = () if history is None else history.active.members
        return tuple(dict.fromkeys((*active, *self.chain_nodes.get(self.parent, ()))))

    def _receipt_advancing_records(self, records):
        """Classify once under ``runtime.lock``; ``None`` means legacy import.

        Only an exact copy of an already verified historical ORDER is omitted.
        All advancing rows retain their dependency order and need the ordinary
        installer. Changed signer subsets, conflicts or uncertain metadata use
        the complete original batch, including ordinary signature checks.
        """
        if not isinstance(records, list) or len(records) > 4096:
            return None
        histories = {chain: (history, history.sequence)
                     for chain, history in self.runtime.adapter.proofs.items()}
        retained = []
        try:
            for row in records:
                if not isinstance(row, dict) or set(row) != {"chain", "certificate"}:
                    return None
                certificate = Certificate.from_dict(row["certificate"])
                body = certificate.body
                chain, sequence = row["chain"], body.get("sequence")
                if (certificate.purpose != "ORDER" or body.get("chain") != chain
                        or type(sequence) is not int or sequence <= 0 or chain not in histories):
                    return None
                history, frontier = histories[chain]
                if sequence <= frontier:
                    # Immutable canonical payloads distinguish JSON booleans,
                    # integers and floats that Python dictionary equality can
                    # conflate (for example epoch 0 and epoch False).
                    known = Certificate.from_dict(history.order_record(sequence))
                    if known != certificate:
                        return None
                else:
                    retained.append(row)
        except (ProtocolRejected, ValueError, KeyError, TypeError):
            return None
        return retained

    async def _checkpoint_vote(self, node, body):
        try:
            answer = await self.runtime.call_peer(node, {"op": "checkpoint_vote", "body": body})
            if not isinstance(answer, dict) or answer.get("body") != body:
                raise ProtocolRejected("CHECKPOINT voter returned different content")
            vote = Vote(**answer["vote"])
            if vote.node != node:
                raise ProtocolRejected("CHECKPOINT vote claims another process")
            Ed25519PublicKey.from_public_bytes(bytes.fromhex(self.runtime.adapter.registry[node])).verify(
                bytes.fromhex(vote.signature), signature_message("CHECKPOINT", body))
            return vote
        except (OSError, ConnectionError, TimeoutError, ProtocolRejected, ValueError, KeyError,
                TypeError, InvalidSignature):
            self.counters["checkpoint_vote_failures"] += 1
            return None

    async def _create_export(self):
        runtime = self.runtime
        async with runtime.lock:
            status = runtime.replica.status()
            # Any active validator can wake the ordered-intent path. Restricting
            # creation to the current primary would stall forever when it dies
            # after source finality but before any export request is pending.
            if not status.get("active") or runtime.adapter.machine.phase != "ACTIVE":
                return
            ledger = self._ledger()
            state = ledger.snapshot()
            pending_count = sum(row["destination_chain"] == self.parent for row in state["pending_exports"].values())
            if pending_count >= self.max_outstanding or not ledger.unexported_operation_ids(self.parent):
                return
            # Prefer the latest finalized current-epoch APPLY.  A transition may
            # leave no such APPLY: the runtime's make_checkpoint intent creates
            # a deterministic no-op APPLY in that case without changing debt.
            source = next(runtime.adapter.history.iter_apply_orders(
                epoch=runtime.adapter.active.epoch, newest=True, require_operations=True), None)
            if source is None:
                refresh = True
                body = None
            else:
                refresh = False
                body = checkpoint_content(runtime.adapter.history, Certificate.from_dict(source), self.parent,
                                          ledger.export_head(self.parent))
                config = runtime.adapter.active
        if refresh:
            await runtime.submit_intent({"kind": "checkpoint_refresh"})
            self.counters["checkpoint_refresh_intents"] += 1
            return
        votes = await asyncio.gather(*(self._checkpoint_vote(node, body) for node in config.members))
        valid = tuple(vote for vote in votes if vote is not None)
        if len(valid) < config.quorum:
            self.counters["checkpoint_quorum_unavailable"] += 1
            return
        certificate = Certificate("CHECKPOINT", canonical(body).decode(), valid)
        verify_certificate(certificate, config, runtime.adapter.registry, "CHECKPOINT")
        async with runtime.lock:
            # Another operation may advance while votes are collected.  Its
            # originals remain owed; only ancestry/epoch must still match.
            if (runtime.adapter.active.digest != config.digest or runtime.adapter.machine.phase != "ACTIVE"
                    or self._ledger().export_head(self.parent) != body["previous_checkpoint"]):
                self.counters["checkpoint_stale_candidates"] += 1
                return
        await runtime.submit_intent({"kind": "queue_export", "checkpoint": certificate.to_dict()})
        self.counters["queue_export_intents"] += 1

    def _due_debt_rows(self, state):
        """Legacy due-query order; subclasses may schedule existing debt."""
        pending = state["pending_exports"]
        ready = self.connection.execute("SELECT checkpoint,attempts FROM stage3_relay_retry "
            "WHERE next_retry<=? ORDER BY turn,checkpoint", (self.clock(),)).fetchall()
        return [(identity, attempts) for identity, attempts in ready
                if pending[identity]["destination_chain"] == self.parent]

    async def _deliver_one(self):
        runtime = self.runtime
        async with runtime.lock:
            if runtime.node_id not in runtime.adapter.active.members:
                return
            state = self._ledger().snapshot()
            pending = state["pending_exports"]
            self._record_retries(pending)
            ready = self._due_debt_rows(state)
            if not ready:
                return
            identity, attempts = ready[0]
            checkpoint = pending[identity]["checkpoint"]
            nodes = self._parent_nodes()
        if not nodes:
            self._retry_result(identity, "no pinned parent peers")
            return
        node = nodes[attempts % len(nodes)]
        self.counters["delivery_attempts"] += 1
        try:
            if self.proof_on_demand and (attempts > 0 or not self.initial_full_proof):
                # Try the receiver's ordinary verifier against its existing
                # durable prefix first. This is a stateless request, not a
                # remembered verification result or an acknowledgement.
                self.counters["proof_probe_attempts"] += 1
                try:
                    response = await runtime.call_peer(node, {"op": "relay_checkpoint",
                        "checkpoint": checkpoint, "records": []})
                except (RPCRejected, ProtocolRejected):
                    # A cold/missing dependency (or any explicit rejection)
                    # gets at most one complete legacy proof in this attempt.
                    # The parent repeats exactly the same acceptance checks.
                    self.counters["proof_fallbacks"] += 1
                    records = await _resolved(runtime.evidence_records())
                    self.counters["proof_records_sent"] += len(records)
                    response = await runtime.call_peer(node, {"op": "relay_checkpoint",
                        "checkpoint": checkpoint, "records": records})
            else:
                # Start this sender's obligation with its complete public proof
                # to avoid a deliberate empty-request rejection at a cold
                # parent. Later attempts use the ordinary verifier with no
                # remembered acceptance, guided only by durable retry count.
                # This counts direct full sends; proof_fallbacks separately
                # counts full sends after a rejected empty request.
                self.counters["proof_full_attempts"] += 1
                if self.proof_on_demand:
                    self.counters["proof_initial_full_attempts"] += 1
                records = await _resolved(runtime.evidence_records())
                self.counters["proof_records_sent"] += len(records)
                response = await runtime.call_peer(node, {"op": "relay_checkpoint",
                    "checkpoint": checkpoint, "records": records})
            if not isinstance(response, dict):
                raise ProtocolRejected("parent returned a malformed checkpoint response")
            if response.get("pending") is True:
                self._retry_result(identity, "parent acceptance pending finality")
                self.counters["parent_pending_responses"] += 1
                return
            if "parent_order" not in response or "records" not in response:
                raise ProtocolRejected("parent response lacks finalized receipt evidence")
            retained_records = None
            if self.receipt_proof_on_demand:
                self.counters["receipt_prefix_checks"] += 1
                try:
                    parent_order = Certificate.from_dict(response["parent_order"])
                    async with runtime.lock:
                        history = runtime.adapter.proofs.get(self.parent)
                        if (history is not None
                                and identity in self._ledger().snapshot()["pending_exports"]):
                            self._ledger().candidate_parent_receipt(parent_order, history, identity)
                            retained_records = self._receipt_advancing_records(response["records"])
                except (ProtocolRejected, ValueError, KeyError, TypeError):
                    # A missing, malformed or incompatible prefix uses the
                    # complete legacy import and ordinary verification below.
                    pass
            if retained_records is not None:
                # Exact historical copies are not newly accepted. Keep every
                # potentially advancing ORDER for fresh ordinary installation.
                self.counters["receipt_proof_records_skipped"] += len(response["records"]) - len(retained_records)
                if retained_records:
                    self.counters["receipt_advancing_batches"] += 1
                    self.counters["receipt_proof_advancing_records"] += len(retained_records)
                    self.counters["receipt_proof_imports"] += 1
                    await runtime.install_evidence(retained_records)
                else:
                    self.counters["receipt_proof_skips"] += 1
            else:
                self.counters["receipt_proof_imports"] += 1
                await runtime.install_evidence(response["records"])
                parent_order = Certificate.from_dict(response["parent_order"])
            async with runtime.lock:
                if identity not in self._ledger().snapshot()["pending_exports"]:
                    self._retry_result(identity, "already discharged")
                    return
                history = runtime.adapter.proofs.get(self.parent)
                if history is None:
                    raise ProtocolRejected("parent receipt has no verified history")
                # Verify now; runtime repeats against current state while
                # constructing the final, rebased receipt APPLY.
                self._ledger().candidate_parent_receipt(parent_order, history, identity)
            await runtime.submit_intent({"kind": "parent_receipt", "checkpoint_digest": identity,
                                         "parent_order": parent_order.to_dict()})
            self._retry_result(identity, "receipt APPLY pending finality")
            self.counters["receipt_intents"] += 1
        except (OSError, ConnectionError, TimeoutError, ProtocolRejected, ValueError, KeyError, TypeError) as exc:
            self._last_error = str(exc)[:512]
            self._retry_result(identity, self._last_error)
            self.counters["delivery_failures"] += 1

    async def tick(self):
        """One bounded scheduling cycle; no queued operation has an expiry."""
        if self._tick_lock.locked() or self.parent is None or self.paused:
            return
        async with self._tick_lock:
            await self._create_export()
            await self._deliver_one()

    def _included_order(self, identity):
        return next(self.runtime.adapter.history.iter_apply_orders(
            state_maps=("anchors",), state_key=identity), None)

    async def dispatch(self, request):
        if request.get("op") == "relay_policy":
            if (not {"op", "enabled"} <= set(request) or set(request) - {"op", "enabled", "source"}
                    or type(request["enabled"]) is not bool):
                raise ProtocolRejected("invalid research relay policy")
            async with self.runtime.lock:
                with self.connection:
                    self.connection.execute("UPDATE stage3_relay_control SET enabled=? WHERE id=1",
                                            (int(request["enabled"]),))
                self.paused = not request["enabled"]
            return {"enabled": not self.paused,
                    "scope": "localhost research scheduling control; not protocol authority"}
        if request.get("op") == "relay_status":
            return self.snapshot()
        required = {"op", "checkpoint", "records"}
        if (request.get("op") != "relay_checkpoint" or not required <= set(request)
                or set(request) - required - {"source"}):
            raise ProtocolRejected("invalid autonomous checkpoint RPC")
        certificate = Certificate.from_dict(request["checkpoint"])
        body = certificate.body
        if body.get("destination_chain") != self.chain or self.parents.get(body.get("chain")) != self.chain:
            raise ProtocolRejected("checkpoint does not follow the pinned hierarchy")
        await self.runtime.install_evidence(request["records"])
        async with self.runtime.lock:
            source = self.runtime.adapter.proofs.get(body["chain"])
            if source is None:
                raise ProtocolRejected("checkpoint has no verified source history")
            source.verify_checkpoint(certificate)
            # A CHECKPOINT QC is not permission to transport an unreplicated
            # export.  Require its exact obligation in a verified source APPLY.
            queued = False
            for row in source.iter_apply_orders(newest=True,
                    state_maps=("pending_exports", "receipts"), state_key=certificate.digest):
                command = row["body"]["command"]
                state = command["state"]
                obligation = state.get("pending_exports", {}).get(certificate.digest,
                              state.get("receipts", {}).get(certificate.digest))
                if obligation is not None and obligation.get("checkpoint") == certificate.to_dict():
                    queued = True
                    break
            if not queued:
                raise ProtocolRejected("checkpoint was not durably exported before transmission")
            existing = self._included_order(certificate.digest)
            if existing is None:
                self._ledger().candidate_accept_checkpoint(certificate, source)
        if existing is None:
            await self.runtime.submit_intent({"kind": "accept_checkpoint", "checkpoint": certificate.to_dict()})
            self.counters["accept_checkpoint_intents"] += 1
            async with self.runtime.lock:
                existing = self._included_order(certificate.digest)
        if existing is None:
            return {"pending": True, "checkpoint_digest": certificate.digest}
        self.counters["finalized_receipt_responses"] += 1
        return {"pending": False, "checkpoint_digest": certificate.digest,
                "parent_order": existing, "records": await _resolved(self.runtime.evidence_records())}

    def snapshot(self):
        ledger = self._ledger()
        state = ledger.snapshot()
        retries = [dict(checkpoint=row[0], attempts=row[1], next_retry=row[2], last_error=row[3], turn=row[4])
                   for row in self.connection.execute("SELECT checkpoint,attempts,next_retry,last_error,turn "
                                                      "FROM stage3_relay_retry ORDER BY turn,checkpoint")]
        return {"chain": self.chain, "parent": self.parent, "paused": self.paused,
                "pending_exports": len(state["pending_exports"]),
                "unexported_originals": 0 if self.parent is None else len(ledger.unexported_operation_ids(self.parent)),
                "unacknowledged_originals": 0 if self.parent is None else len(ledger.unacknowledged_operation_ids(self.parent)),
                "receipt_count": len(state["receipts"]), "retry_schedule": retries,
                "counters": dict(self.counters), "last_error": self._last_error,
                "max_outstanding_exports": self.max_outstanding,
                "proof_on_demand": self.proof_on_demand,
                "initial_full_proof": self.initial_full_proof,
                "receipt_proof_on_demand": self.receipt_proof_on_demand}

    async def _run(self):
        while not self.runtime.stop_event.is_set():
            try:
                await self.tick()
            except ProtocolRejected as exc:
                self._last_error = str(exc)[:512]
                self.counters["scheduling_rejections"] += 1
            except (sqlite3.Error, OSError) as exc:
                self.runtime.fatal_error = type(exc).__name__
                self.runtime.stop_event.set()
                raise
            await asyncio.sleep(self.interval)

    async def start(self):
        if self._task is None:
            supervisor = getattr(self.runtime, "_task", None)
            self._task = (supervisor("relay", self._run()) if supervisor is not None
                          else asyncio.create_task(self._run()))

    async def close(self):
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None
