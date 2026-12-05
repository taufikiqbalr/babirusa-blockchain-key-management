"""Opt-in current-slot rollback ownership around the unchanged voting body.

Completed-slot compaction already exists in the baseline. This transaction
avoids cloning immutable historical ORDER payloads on every current envelope;
it does not change votes, verification, handlers, persistence or wire formats.
The runtime must retain its ordinary no-await voting lock. Native death and
storage failure still use the ordinary durable certified-prefix recovery.
"""
from __future__ import annotations

from collections import Counter
from copy import deepcopy
import math
import sqlite3
from types import FunctionType, MethodType

from ..common import ProtocolRejected
from ..continuity import ContinuityLedger, EpochHistory
from ..epoch import EpochMachine
from ..stage2.application import Stage2Adapter
from ..stage2.storage import DurableStore
from ..stage2.voting import Replica
from ..stage5c.compaction import SealedSlotStore
from ..stage6f.routing import RoutingReplica
from ..stage6i.application import (AtomicProofAdapter, _ordinary_kernel,
    _HISTORY_FIELDS, _MACHINE_FIELDS, _VALIDATOR_FIELDS)
from ..validation import LedgerValidator


_REPLICA_FIELDS = frozenset({"active_voting_only", "routing_counters", "node_id",
    "key", "registry", "participants", "adapter", "store", "state", "_out",
    "_scoped_receive", "receive_counters", "_scoped_receiver"})
_BASE_ADAPTER_FIELDS = frozenset({"genesis", "registry", "parents", "admitted_nodes",
    "ledger", "initial_state", "proofs", "history"})
_ATOMIC_ADAPTER_FIELDS = _BASE_ADAPTER_FIELDS | {"_atomic_proof_import", "atomic_import_counters"}
_STATE_FIELDS = frozenset({"slots", "history", "future", "requests"})
_SLOT_FIELDS = frozenset({"view", "proposals", "prepares", "commits", "prepare_sent",
    "commit_sent", "proposal_sent", "prepared", "commit_qc", "order_lock", "order_sent",
    "order_votes", "view_changes", "new_views", "vc_sent", "request"})
_FROZEN_RECEIVE = Replica.receive
_DESCRIPTORS = tuple((cls, tuple((k, v) for k, v in vars(cls).items()
    if k != "__slotnames__")) for cls in
    (Replica, RoutingReplica, DurableStore, SealedSlotStore, ContinuityLedger))


def _kernel_unchanged():
    if not _ordinary_kernel():
        return False
    for cls, expected in _DESCRIPTORS:
        current = vars(cls)
        slots = current.get("__slotnames__")
        if "__slotnames__" in current and (type(slots) is not list or slots):
            return False
        if (len(current) - ("__slotnames__" in current) != len(expected)
                or any(current.get(k) is not v for k, v in expected)):
            return False
    return True


def _mutable_ids(roots):
    """Read built-in JSON ownership only; this authenticates no input or state."""
    found, pending = set(), list(roots)
    while pending:
        value = pending.pop()
        kind = type(value)
        if kind in (dict, list):
            identity = id(value)
            if identity in found:
                continue
            found.add(identity)
            if kind is dict:
                if any(type(k) is not str for k in value):
                    return None
                pending.extend(value.values())
            else:
                pending.extend(value)
        elif kind is float:
            if not math.isfinite(value):
                return None
        elif value is not None and kind not in (str, int, bool):
            return None
    return found


class ScopedReceiveReplica(RoutingReplica):
    def __init__(self, *args, scoped_receive=False, **kwargs):
        if type(scoped_receive) is not bool:
            raise ProtocolRejected("scoped_receive must be a boolean")
        self._scoped_receive = scoped_receive
        self.receive_counters = Counter()
        # Keep the exact ordinary code object and handlers. The only replaced
        # global binding controls the rollback copy, not incoming authentication.
        body = FunctionType(_FROZEN_RECEIVE.__code__, dict(_FROZEN_RECEIVE.__globals__,
            deepcopy=self._receive_copy), _FROZEN_RECEIVE.__name__,
            _FROZEN_RECEIVE.__defaults__, _FROZEN_RECEIVE.__closure__)
        self._scoped_receiver = MethodType(body, self)
        super().__init__(*args, **kwargs)

    @property
    def scoped_receive(self):
        return self._scoped_receive

    def _supported_context(self):
        if (type(self) is not ScopedReceiveReplica or set(vars(self)) != _REPLICA_FIELDS
                or not _kernel_unchanged() or type(self._out) is not list or self._out):
            return False
        adapter = self.adapter
        expected = (_BASE_ADAPTER_FIELDS if type(adapter) is Stage2Adapter else
            _ATOMIC_ADAPTER_FIELDS if type(adapter) is AtomicProofAdapter else None)
        if (expected is None or set(vars(adapter)) != expected
                or type(adapter.proofs) is not dict or type(adapter.parents) is not dict
                or adapter.proofs.get(adapter.genesis.chain) is not adapter.history):
            return False
        histories, machines = set(), set()
        for chain, history in adapter.proofs.items():
            if (type(history) is not EpochHistory or set(vars(history)) != _HISTORY_FIELDS
                    or chain != history.chain or id(history) in histories
                    or type(history.machine) is not EpochMachine
                    or set(vars(history.machine)) != _MACHINE_FIELDS
                    or id(history.machine) in machines):
                return False
            histories.add(id(history))
            machines.add(id(history.machine))
            validator = history.machine._application_validator
            if validator is not None and (type(validator) is not LedgerValidator
                    or set(vars(validator)) != _VALIDATOR_FIELDS
                    or validator.chain != chain or validator.histories is not adapter.proofs
                    or type(validator.parent_by_chain) is not dict
                    or validator.parent_by_chain != adapter.parents):
                return False
        store = self.store
        if type(store) is SealedSlotStore:
            if (set(vars(store)) != {"original", "adapter", "connection", "path"}
                    or store.adapter is not adapter or type(store.original) is not DurableStore
                    or store.connection is not store.original.connection
                    or store.path != store.original.path):
                return False
            store = store.original
        return (type(store) is DurableStore and set(vars(store)) == {"connection", "path"}
            and type(store.connection) is sqlite3.Connection and type(store.path) is str)

    def _rollback_plan(self, state):
        if (type(state) is not dict or set(state) not in
                (_STATE_FIELDS, _STATE_FIELDS | {"application_snapshot"})
                or type(state["slots"]) is not dict or type(state["history"]) is not list
                or type(state["future"]) is not list or type(state["requests"]) is not dict
                or state["requests"] or len(state["history"]) != self.adapter.sequence):
            return None
        current_key = self._slot_key()
        current = state["slots"].get(current_key)
        shared = [*state["history"], *state["future"], state["requests"]]
        if "application_snapshot" in state:
            shared.append(state["application_snapshot"])
        for key, slot in state["slots"].items():
            if type(key) is not str or type(slot) is not dict or set(slot) != _SLOT_FIELDS:
                return None
            if key != current_key:
                try:
                    _, encoded = key.rsplit(":", 1)
                    sequence = int(encoded)
                except (ValueError, TypeError):
                    return None
                # _drain_future can mutate all successors reached in this call.
                # Only successors allocated after the snapshot may be omitted.
                if str(sequence) != encoded or not 1 <= sequence <= self.adapter.sequence:
                    return None
                shared.append(slot)
        owned = {id(state), id(state["slots"]), id(state["history"]), id(state["future"]), id(self._out)}
        if len(owned) != 5:
            return None
        current_ids = _mutable_ids([] if current is None else [current])
        shared_ids = _mutable_ids(shared)
        if (current_ids is None or shared_ids is None or current_ids & owned
                or shared_ids & (owned | current_ids)):
            return None
        return current_key, current

    def _receive_copy(self, value, memo=None):
        # The same ordinary function also copies a newly buffered future
        # message. Such input must retain its complete isolated JSON ownership.
        if value is not self.state or not self._supported_context():
            return deepcopy(value, memo)
        plan = self._rollback_plan(value)
        if plan is None:
            self.receive_counters["fallback_snapshots"] += 1
            return deepcopy(value, memo)
        key, current = plan
        result = dict(value)
        result["slots"] = dict(value["slots"])
        if current is not None:
            result["slots"][key] = deepcopy(current)
        result["history"] = list(value["history"])
        result["future"] = list(value["future"])
        self.receive_counters["scoped_snapshots"] += 1
        return result

    def receive(self, message):
        if not self.scoped_receive or not self._supported_context():
            if self.scoped_receive:
                self.receive_counters["fallback_contexts"] += 1
            return super().receive(message)
        return self._scoped_receiver(message)


_DESCRIPTORS += ((ScopedReceiveReplica, tuple(vars(ScopedReceiveReplica).items())),)
