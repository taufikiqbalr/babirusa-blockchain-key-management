"""Fresh queue ownership gates for redundant relay work, never finality.

The replicated ledger remains authoritative. These optional gates leave the
intent, debt and retry schedule intact, and reconstruct candidates on every
use. No signature result, candidate, peer acknowledgement or prefix is cached.
"""
from __future__ import annotations

import json
from types import CodeType, FunctionType, MethodType

from abobft.common import Certificate, ProtocolRejected, canonical
from abobft.continuity import EpochHistory
from abobft.stage3.intents import IntentService
from abobft.stage5b.telemetry import Recorder, RuntimeTelemetry
from abobft.stage6g.intents import CompactIntentService
from abobft.stage6g.receipts import _checked_record, candidate_compact_parent_receipt
from abobft.stage6h.intents import PipelineIntentService
from abobft.stage6k.intents import BatchIntentService
from abobft.stage6p.relay import FrontierLadderRelayService
from abobft.stage6q.intents import AdministrativeIntentService


MAX_QUEUED_WORK_ROWS = 16
_SERVICES = (IntentService, CompactIntentService, PipelineIntentService,
             BatchIntentService, AdministrativeIntentService)
_SERVICE_HOOKS = ("_candidate", "_normalize", "_queued_rows", "_prepare_candidate_prefix",
                  "tick", "submit")
_HISTORY_HOOKS = ("configuration_for", "order_record", "apply_record", "verify_checkpoint")
# Exact built-in descriptors are a compatibility guard, not a trust substitute.
_SERVICE_METHODS = {cls: {name: getattr(cls, name) for name in _SERVICE_HOOKS}
                    for cls in _SERVICES}
_HISTORY_METHODS = {name: getattr(EpochHistory, name) for name in _HISTORY_HOOKS}
_TELEMETRY_INSTALL = RuntimeTelemetry._install
_TELEMETRY_SUBMIT_CODE = next(code for code in _TELEMETRY_INSTALL.__code__.co_consts
                            if type(code) is CodeType and code.co_name == "submit")


def _ordinary_telemetry_submit(service, wrapper, ordinary):
    """Recognize the existing observation wrapper, never an arbitrary hook.

    Production attaches RuntimeTelemetry after building the runtime. Its exact
    submit wrapper delegates to this service's original bound method; the gate
    does not call it or treat its observations as candidate validity.
    """
    if (type(wrapper) is not FunctionType or wrapper.__code__ is not _TELEMETRY_SUBMIT_CODE
            or wrapper.__globals__ is not _TELEMETRY_INSTALL.__globals__
            or RuntimeTelemetry._install is not _TELEMETRY_INSTALL
            or wrapper.__defaults__ is not None or wrapper.__kwdefaults__ is not None
            or wrapper.__closure__ is None):
        return False
    try:
        cells = {name: cell.cell_contents for name, cell in
                 zip(wrapper.__code__.co_freevars, wrapper.__closure__)}
        original, runtime, owner, recorder = (
            cells["original_submit"], cells["runtime"], cells["self"], cells["recorder"])
        return (type(original) is MethodType and original.__self__ is service
                and original.__func__ is ordinary and runtime is service.runtime
                and type(owner) is RuntimeTelemetry and owner.runtime is runtime
                and type(recorder) is Recorder and owner.recorder is recorder)
    except (KeyError, ValueError, AttributeError, TypeError):
        return False


class QueuedWorkRelayService(FrontierLadderRelayService):
    def __init__(self, runtime, config=None, **kwargs):
        values = (config or {}).get("stage6r", {})
        if (type(values) is not dict or any(type(values.get(name, False)) is not bool
                for name in ("queued_export_gate", "queued_receipt_gate"))):
            raise ProtocolRejected("stage6r queued work gates must be explicitly boolean")
        self.queued_export_gate = values.get("queued_export_gate", False)
        self.queued_receipt_gate = values.get("queued_receipt_gate", False)
        super().__init__(runtime, config, **kwargs)

    def _queue_connection(self):
        adapter = self.runtime.adapter
        if adapter.active.chain != self.chain or adapter.parents.get(self.chain) != self.parent:
            return None
        service = getattr(self.runtime, "intents", None)
        cls = type(service)
        if cls not in _SERVICE_METHODS:
            return None
        for name, method in _SERVICE_METHODS[cls].items():
            if getattr(cls, name) is not method:
                return None
            if name in vars(service) and not (name == "submit" and
                    _ordinary_telemetry_submit(service, vars(service)[name], method)):
                return None
        connection = getattr(service, "connection", None)
        if connection is not self.connection or service.runtime is not self.runtime:
            return None
        return connection

    @staticmethod
    def _ordinary_history(history):
        return (type(history) is EpochHistory
                and not any(name in vars(history) or getattr(type(history), name) is not method
                            for name, method in _HISTORY_METHODS.items()))

    def _queued_rows(self, kind):
        """Caller holds runtime.lock. Storage errors retain fail-stop semantics."""
        connection = self._queue_connection()
        if connection is None:
            self.counters["queued_work_unsupported_contexts"] += 1
            return ()
        return connection.execute("SELECT payload FROM stage3_intents "
            "WHERE kind=? AND status='queued' ORDER BY position LIMIT ?",
            (kind, MAX_QUEUED_WORK_ROWS)).fetchall()

    def _queued_serial_export(self, ledger, config, state):
        history = self.runtime.adapter.history
        if not self._ordinary_history(history):
            self.counters["queued_work_unsupported_contexts"] += 1
            return False
        for encoded, in self._queued_rows("queue_export"):
            self.counters["queued_work_export_rows_checked"] += 1
            try:
                intent = json.loads(encoded)
                if (type(intent) is not dict or set(intent) != {"kind", "checkpoint"}
                        or intent["kind"] != "queue_export"):
                    continue
                certificate = Certificate.from_dict(intent["checkpoint"])
                body = certificate.body
                if (certificate.purpose != "CHECKPOINT" or body.get("chain") != self.chain
                        or body.get("destination_chain") != self.parent
                        or type(body.get("epoch")) is not int or body["epoch"] != config.epoch
                        or body.get("configuration") != config.digest
                        or body.get("previous_checkpoint") != ledger.export_head(self.parent)):
                    continue
                candidate = ledger.candidate_queue_export(certificate, history)
                # An ineffective/replayed row cannot suppress new collection.
                identity = certificate.digest
                if (identity not in state["pending_exports"] and identity not in state["receipts"]
                        and identity in candidate["pending_exports"]
                        and canonical(candidate["pending_exports"][identity]["checkpoint"])
                            == canonical(certificate.to_dict())):
                    return True
            except (ProtocolRejected, KeyError, TypeError, ValueError, AttributeError, IndexError):
                self.counters["queued_work_export_unusable_rows"] += 1
        return False

    async def _create_export(self):
        # H retains its complete existing gate/quorum/task behavior, with no R
        # serial-export suppression counted even in a directly composed fixture.
        if not self.queued_export_gate or self.pipelined_exports:
            return await super()._create_export()
        runtime = self.runtime
        async with runtime.lock:
            if (self._closing or self.paused or runtime.fatal_error is not None
                    or runtime.stop_event.is_set()):
                return
            status = runtime.replica.status()
            if status.get("active") and runtime.adapter.machine.phase == "ACTIVE":
                ledger = self._ledger()
                state = ledger.snapshot()
                pending = sum(row["destination_chain"] == self.parent
                              for row in state["pending_exports"].values())
                if (pending < self.max_outstanding and ledger.unexported_operation_ids(self.parent)
                        and self._queued_serial_export(ledger, runtime.adapter.active, state)):
                    self.counters["queued_work_export_rounds_avoided"] += 1
                    return
        # No await occurred before releasing the lock; the ordinary creator
        # captures and rechecks its own epoch/ancestry across its vote awaits.
        return await super()._create_export()

    def _queued_receipts(self, ledger, state, due):
        adapter = self.runtime.adapter
        if adapter.parents.get(self.chain) != self.parent:
            return set()
        history = adapter.proofs.get(self.parent)
        if not self._ordinary_history(history):
            self.counters["queued_work_unsupported_contexts"] += 1
            return set()
        service = getattr(self.runtime, "intents", None)
        compact = getattr(service, "compact_receipts", False)
        if type(compact) is not bool:
            return set()
        pending, gated = state["pending_exports"], set()
        for encoded, in self._queued_rows("parent_receipt"):
            self.counters["queued_work_receipt_rows_checked"] += 1
            try:
                intent = json.loads(encoded)
                if (type(intent) is not dict
                        or set(intent) != {"kind", "checkpoint_digest", "parent_order"}
                        or intent["kind"] != "parent_receipt"):
                    continue
                identity = intent["checkpoint_digest"]
                if (type(identity) is not str or identity not in due or identity not in pending
                        or identity in state["receipts"]
                        or pending[identity]["destination_chain"] != self.parent):
                    continue
                certificate = Certificate.from_dict(intent["parent_order"])
                if certificate.body.get("chain") != self.parent:
                    continue
                if compact:
                    candidate = candidate_compact_parent_receipt(ledger, certificate, history, identity)
                else:
                    # Legacy builder avoids checking an exact stored signer
                    # subset; scheduling must still authenticate it each time.
                    _checked_record(certificate, history)
                    candidate = ledger.candidate_parent_receipt(certificate, history, identity)
                receipt = candidate["receipts"].get(identity)
                remaining = {key: row for key, row in pending.items() if key != identity}
                if (type(receipt) is dict and receipt.get("parent_chain") == self.parent
                        and receipt.get("parent_order") == certificate.digest
                        and canonical(receipt.get("checkpoint")) == canonical(pending[identity]["checkpoint"])
                        and canonical(candidate["pending_exports"]) == canonical(remaining)):
                    gated.add(identity)
            except (ProtocolRejected, KeyError, TypeError, ValueError, AttributeError, IndexError):
                self.counters["queued_work_receipt_unusable_rows"] += 1
        return gated

    def _due_debt_rows(self, state):
        ready = super()._due_debt_rows(state)
        if not self.queued_receipt_gate or not ready:
            return ready
        if self.runtime.fatal_error is not None or self.runtime.stop_event.is_set():
            return ready
        gated = self._queued_receipts(self._ledger(), state, {identity for identity, _ in ready})
        self.counters["queued_work_receipt_deliveries_avoided"] += len(gated)
        # Preserve the inherited order, every retry row and its backoff. A
        # removed/corrupt queue entry makes the ordinary debt immediately due.
        return [row for row in ready if row[0] not in gated]
