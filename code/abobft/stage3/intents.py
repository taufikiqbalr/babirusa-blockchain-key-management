"""Durable logical requests, rebased only before entering a new BFT slot.

Queue admission is not finality. The queue can be bounded without deleting
finalized key operations or checkpoint debt. The replicated ledger remains the
authority: completed intent rows are an audit trail, not a second state machine.
"""
from __future__ import annotations

import json
from collections import Counter

from abobft.common import Certificate, ProtocolRejected, canonical, digest
from abobft.continuity import ContinuityLedger
from abobft.stage2.tcp import RPCRejected


class IntentService:
    KINDS = {"key_update", "queue_export", "accept_checkpoint", "parent_receipt",
             "checkpoint_refresh", "control"}

    def __init__(self, runtime, config=None):
        self.runtime = runtime
        settings = (config or {}).get("stage3", {})
        self.limit = settings.get("intent_queue_limit", 256)
        if type(self.limit) is not int or not 1 <= self.limit <= 65536:
            raise ValueError("invalid intent admission limit")
        self.key_batch_max_operations = settings.get("intent_key_batch_max_operations", 32)
        if (type(self.key_batch_max_operations) is not int
                or not 1 <= self.key_batch_max_operations <= 32):
            raise ValueError("key batch operation limit must be an integer in [1, 32]")
        self.connection = runtime.proof_journal.connection
        self.connection.execute("CREATE TABLE IF NOT EXISTS stage3_intents "
            "(id TEXT PRIMARY KEY, position INTEGER UNIQUE, kind TEXT NOT NULL,payload TEXT NOT NULL,"
            "status TEXT NOT NULL,attempts INTEGER NOT NULL DEFAULT 0,last_error TEXT NOT NULL DEFAULT '')")
        self.connection.commit()
        self.counters = Counter()

    def _normalize(self, intent):
        if not isinstance(intent, dict) or intent.get("kind") not in self.KINDS:
            raise ProtocolRejected("unknown logical request kind")
        required = {"key_update": {"operations"}, "queue_export": {"checkpoint"},
            "accept_checkpoint": {"checkpoint"}, "parent_receipt": {"checkpoint_digest", "parent_order"},
            "checkpoint_refresh": set(), "control": {"command"}}[intent["kind"]] | {"kind"}
        if set(intent) != required:
            raise ProtocolRejected("invalid logical request fields")
        if intent["kind"] == "key_update" and (not isinstance(intent["operations"], list)
                or not 1 <= len(intent["operations"]) <= 32):
            raise ProtocolRejected("invalid key-operation admission bounds")
        if intent["kind"] == "key_update":
            from abobft.keys import verify_operation
            for operation in intent["operations"]:
                verify_operation(operation)
        if intent["kind"] == "control" and (not isinstance(intent["command"], dict)
                or intent["command"].get("type") not in {"PREPARE", "ACTIVATE", "ABORT"}
                or not isinstance(intent["command"].get("transition_id"), str)):
            raise ProtocolRejected("invalid logical transition control")
        if len(canonical(intent)) > 1024 * 1024:
            raise ProtocolRejected("logical request exceeds admission byte bound")
        return json.loads(canonical(intent))

    async def submit(self, intent):
        async with self.runtime.lock:
            intent = self._normalize(intent)
            identity_input = intent
            if intent["kind"] == "checkpoint_refresh":
                identity_input = {**intent, "configuration": self.runtime.adapter.active.digest}
            elif intent["kind"] in {"queue_export", "accept_checkpoint"}:
                identity_input = {"kind": intent["kind"], "checkpoint": Certificate.from_dict(intent["checkpoint"]).digest}
            identity = digest(identity_input)
            row = self.connection.execute("SELECT status FROM stage3_intents WHERE id=?", (identity,)).fetchone()
            if row is None:
                count = self.connection.execute("SELECT COUNT(*) FROM stage3_intents WHERE status='queued'").fetchone()[0]
                if count >= self.limit:
                    self.counters["admission_rejected_full"] += 1
                    raise ProtocolRejected("logical request queue is full; retry admission")
                position = self.connection.execute("SELECT COALESCE(MAX(position),0)+1 FROM stage3_intents").fetchone()[0]
                self.runtime._core_call(self._insert, identity, position, intent)
                status = "queued"
            else:
                status = row[0]
            return {"intent_id": identity, "status": status, "finalized": status == "done",
                    "finalized_semantics": "desired effect observed in certified ledger"}

    def _insert(self, identity, position, intent):
        with self.connection:
            self.connection.execute("INSERT INTO stage3_intents(id,position,kind,payload,status) VALUES(?,?,?,?,'queued')",
                                    (identity, position, intent["kind"], canonical(intent).decode()))

    def _candidate(self, intent):
        adapter = self.runtime.adapter
        ledger = ContinuityLedger(adapter.active.chain, adapter.machine.application_state)
        state, kind = ledger.snapshot(), intent["kind"]
        if kind == "control":
            command = intent["command"]
            resolved = adapter.machine.transition_history
            transition = command.get("transition_id")
            if transition in resolved:
                if (command.get("type") == "PREPARE"
                        and command.get("candidate") != resolved[transition]["candidate"]):
                    raise ObsoleteIntent("transition identifier was resolved for another candidate")
                expected = {"ACTIVATE": "ACTIVATED", "ABORT": "ABORTED"}.get(command.get("type"))
                if expected and resolved[transition]["status"] != expected:
                    raise ObsoleteIntent("transition resolved with the opposite decision")
                return None
            if command.get("type") == "PREPARE" and adapter.machine.pending_transition:
                if adapter.machine.pending_transition["transition_id"] == transition:
                    if command.get("candidate") != adapter.machine.pending_transition["candidate"]:
                        raise ObsoleteIntent("transition identifier was prepared for another candidate")
                    return None
            return command
        if kind == "key_update":
            candidate = ledger.candidate_operations(intent["operations"])
        elif kind in {"queue_export", "accept_checkpoint"}:
            cert = Certificate.from_dict(intent["checkpoint"])
            source = adapter.proofs.get(cert.body["chain"])
            if source is None:
                raise ProtocolRejected("checkpoint source evidence is unavailable")
            if kind == "queue_export":
                if cert.digest in state["pending_exports"] or cert.digest in state["receipts"]:
                    return None
                parent = cert.body["destination_chain"]
                if cert.body["previous_checkpoint"] != ledger.export_head(parent):
                    # A competing certified export was ordered first. Its exact
                    # contents remain owed; the relay will derive the next CP.
                    raise ObsoleteIntent("export ancestry was superseded")
                candidate = ledger.candidate_queue_export(cert, source)
            else:
                candidate = ledger.candidate_accept_checkpoint(cert, source)
        elif kind == "parent_receipt":
            cert = Certificate.from_dict(intent["parent_order"])
            history = adapter.proofs.get(cert.body["chain"])
            if history is None:
                raise ProtocolRejected("parent receipt evidence is unavailable")
            candidate = ledger.candidate_parent_receipt(cert, history, intent["checkpoint_digest"])
        else:  # Current-epoch APPLY makes old originals attestable after ACTIVATE.
            for row in adapter.history.to_dict()["orders"]:
                if row["body"]["epoch"] == adapter.active.epoch and row["body"]["command"].get("type") == "APPLY":
                    return None
            return {"type": "APPLY", "state": state}
        return None if candidate == state else {"type": "APPLY", "state": candidate}

    def _mark(self, identity, status, error=""):
        with self.connection:
            self.connection.execute("UPDATE stage3_intents SET status=?,attempts=attempts+1,last_error=? WHERE id=?",
                                    (status, str(error)[:512], identity))

    def _ready_key_prefix(self, rows, index, intent, command):
        """Extend a first valid candidate without skipping any queue boundary.

        The existing attempts/position query determines adjacency. A single
        existing intent keeps its original admission contract (up to 32 ops);
        the configured cap only limits combining additional rows. A cap of one
        therefore disables combining without rejecting existing multi-op APIs.
        """
        merged, candidate = intent, command
        operations = list(intent["operations"])
        for _, encoded in rows[index + 1:]:
            try:
                following = json.loads(encoded)
                if following.get("kind") != "key_update":
                    break
                joined = operations + following["operations"]
                if len(joined) > self.key_batch_max_operations:
                    break
                # Normalize authenticates every operation before sorting, owns
                # the JSON, and enforces the existing 32-op/1-MiB intent cap.
                # Keep duplicates in the list: the ordinary ledger builder
                # decides exact idempotence versus conflicting identities.
                proposed = self._normalize({"kind": "key_update", "operations": joined})
                proposed["operations"].sort(key=lambda op: (
                    op["owner_id"], op["version"], op["operation_id"]))
                proposed_command = self._candidate(proposed)
                if proposed_command is None:
                    break
            except (ProtocolRejected, KeyError, TypeError, ValueError, IndexError):
                # Leave the incompatible row and all later rows untouched.
                # A later ordinary tick retains its existing deferral policy.
                break
            merged, candidate = proposed, proposed_command
            operations = list(proposed["operations"])
        return merged, candidate

    def _queued_rows(self, frozen):
        """Legacy bounded admission order; subclasses may schedule requests."""
        return self.connection.execute("SELECT id,payload FROM stage3_intents WHERE status='queued' "
            "ORDER BY CASE WHEN ?=1 AND kind='control' THEN 0 ELSE 1 END,attempts,position LIMIT 16",
            (frozen,)).fetchall()

    def _prepare_candidate_prefix(self, rows, index, intent, command):
        """Preserve ordinary ready-key batching; allow versioned schedulers."""
        if intent["kind"] == "key_update":
            return self._ready_key_prefix(rows, index, intent, command)
        return intent, command

    async def tick(self):
        runtime = self.runtime
        forward = None
        async with runtime.lock:
            # The voting core permits one unfinished position. Candidate
            # construction is pure, often copying the complete ledger and
            # validating dependencies; it cannot admit another command while
            # that position is pending. Leave all queue rows untouched until
            # signed consensus finality releases the position.
            if runtime.replica.status().get("pending"):
                return
            # Attempt count rotates unavailable jobs. Resolution controls must
            # remain reachable while application updates are frozen.
            frozen = int(runtime.adapter.machine.phase != "ACTIVE")
            rows = self._queued_rows(frozen)
            for index, (identity, encoded) in enumerate(rows):
                intent = json.loads(encoded)
                try:
                    command = self._candidate(intent)
                    if command is None:
                        runtime._core_call(self._mark, identity, "done")
                        self.counters["completed"] += 1
                        continue
                    status = runtime.replica.status()
                    if status.get("pending"):
                        return
                    if runtime.adapter.machine.phase != "ACTIVE" and intent["kind"] != "control":
                        runtime._core_call(self._mark, identity, "queued", "application frozen during transition")
                        continue
                    intent, command = self._prepare_candidate_prefix(rows, index, intent, command)
                    if status["leader"] != runtime.node_id:
                        forward = (status["leader"], identity, intent, command, status.get("active"))
                        if status.get("active"):
                            # Any active requester can start the idle position.
                            # A Byzantine primary's queue acknowledgement must
                            # not suppress a correct replica's progress timer.
                            runtime.transport.send_many(runtime._core_call(runtime.replica.propose, command))
                            runtime._observe_progress()
                        break
                    runtime.transport.send_many(runtime._core_call(runtime.replica.propose, command))
                    runtime._observe_progress()
                    self.counters["proposed"] += 1
                    return
                except ObsoleteIntent as exc:
                    runtime._core_call(self._mark, identity, "superseded", str(exc))
                except (ProtocolRejected, KeyError, TypeError, ValueError) as exc:
                    # An unavailable checkpoint predecessor can become valid
                    # after anti-entropy. Do not silently acknowledge it.
                    runtime._core_call(self._mark, identity, "queued", str(exc))
                    self.counters["deferred"] += 1
        if forward:
            peer, identity, intent, command, active = forward
            try:
                await runtime.call_peer(peer, {"op": "intent", "intent": intent})
                self.counters["forwarded"] += 1
            except (OSError, ConnectionError, TimeoutError, ProtocolRejected, RPCRejected):
                self.counters["forward_unavailable"] += 1
                # Wake an idle failed-primary slot without replacing an
                # existing request, prepared certificate or committed lock.
                if active:
                    async with runtime.lock:
                        status = runtime.replica.status()
                        if not status.get("pending"):
                            try:
                                command = self._candidate(intent)
                                if command is not None:
                                    runtime.transport.send_many(runtime._core_call(runtime.replica.propose, command))
                                    runtime._observe_progress()
                            except (ProtocolRejected, KeyError, TypeError, ValueError):
                                pass

    async def dispatch(self, request):
        intent = {"kind": "key_update", "operations": request["operations"]} if request.get("op") == "key_update" else request["intent"]
        return await self.submit(intent)


class ObsoleteIntent(ProtocolRejected):
    pass
