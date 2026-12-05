"""Opt-in, target-scoped transactions for authenticated dependency imports.

This changes rollback ownership, not proof validity. A single next ORDER for
an existing foreign history is verified by the ordinary importer against an
isolated speculative history. All other inputs retain Stage2Adapter's complete
rollback path. Callers must hold the same no-await runtime lock required by
the ordinary adapter; this is not a concurrent or hardware-atomic transaction.
"""
from __future__ import annotations

from collections import Counter
from copy import deepcopy

from ..common import Configuration, ProtocolRejected
from ..continuity import EpochHistory
from ..epoch import EpochMachine
from ..stage2.application import Stage2Adapter
from ..validation import LedgerValidator


_HISTORY_FIELDS = frozenset({"genesis", "registry", "_initial_state", "machine",
    "_orders", "_configurations", "_ranges", "_applies"})
_MACHINE_FIELDS = frozenset({"_genesis", "_registry", "_application_validator",
    "_initial_application_state", "_active", "_sequence", "_log_head", "_phase",
    "_application_height", "_application_state", "_pending", "_history", "_orders"})
_VALIDATOR_FIELDS = frozenset({"chain", "histories", "parent_by_chain"})
_ADAPTER_FIELDS = frozenset({"genesis", "registry", "parents", "admitted_nodes",
    "ledger", "initial_state", "proofs", "history", "_atomic_proof_import", "atomic_import_counters"})
_HISTORY_MUTABLE = ("_orders", "_configurations", "_ranges", "_applies")
_MACHINE_MUTABLE = ("_active", "_sequence", "_log_head", "_phase",
    "_application_height", "_application_state", "_pending", "_history", "_orders")
# Exact built-in types alone do not exclude class monkey-patches. In particular,
# arbitrary callbacks or source-history hooks must use the original transaction.
_KERNEL_DESCRIPTORS = tuple((cls, tuple((k, v) for k, v in vars(cls).items()
    if k != "__slotnames__")) for cls in
    (EpochHistory, EpochMachine, LedgerValidator, Stage2Adapter))
_IMPORT_ERRORS = (ProtocolRejected, KeyError, TypeError, ValueError, IndexError, AttributeError)


def _ordinary_kernel() -> bool:
    for cls, expected in _KERNEL_DESCRIPTORS:
        current = vars(cls)
        # copyreg lazily annotates ordinary unslotted classes during deepcopy.
        # Its empty list does not add a method, callback, or instance field.
        slots = current.get("__slotnames__")
        if "__slotnames__" in current and (type(slots) is not list or slots):
            return False
        if (len(current) - ("__slotnames__" in current) != len(expected)
                or any(current.get(k) is not v for k, v in expected)):
            return False
    return True


class AtomicProofAdapter(Stage2Adapter):
    """Preserve existing histories while isolating one advancing proof import.

    No certificate, key, verification result, or application candidate is cached.
    Counters describe code-path use only and confer no proof authority.
    """

    def __init__(self, *args, atomic_proof_import=False, **kwargs):
        if type(atomic_proof_import) is not bool:
            raise ProtocolRejected("atomic_proof_import must be a boolean")
        super().__init__(*args, **kwargs)
        self._atomic_proof_import = atomic_proof_import
        self.atomic_import_counters = Counter()

    @property
    def atomic_proof_import(self):
        return self._atomic_proof_import

    def _scoped_target(self, records, genesis_by_chain):
        """Classify ownership only. The ordinary importer still authenticates it."""
        if (type(self) is not AtomicProofAdapter or set(vars(self)) != _ADAPTER_FIELDS
                or not self.atomic_proof_import or not _ordinary_kernel()
                or type(records) is not list or len(records) != 1
                or type(self.proofs) is not dict or type(self.parents) is not dict
                or type(genesis_by_chain) is not dict):
            return None
        row = records[0]
        if type(row) is not dict or set(row) != {"chain", "certificate"}:
            return None
        chain, raw = row["chain"], row["certificate"]
        if (type(chain) is not str or chain == self.genesis.chain
                or chain not in genesis_by_chain or chain not in self.proofs
                or type(raw) is not dict or type(raw.get("body")) is not dict):
            return None
        body = raw["body"]
        sequence = body.get("sequence")
        if body.get("chain") != chain or type(sequence) is not int:
            return None
        histories, machines = set(), set()
        for name, history in self.proofs.items():
            if (type(name) is not str or type(history) is not EpochHistory
                    or set(vars(history)) != _HISTORY_FIELDS
                    or type(history.genesis) is not Configuration
                    or history.chain != name or id(history) in histories
                    or type(history.machine) is not EpochMachine
                    or set(vars(history.machine)) != _MACHINE_FIELDS
                    or id(history.machine) in machines):
                return None
            histories.add(id(history))
            machines.add(id(history.machine))
            validator = history.machine._application_validator
            if validator is not None and (
                    type(validator) is not LedgerValidator
                    or set(vars(validator)) != _VALIDATOR_FIELDS
                    or validator.chain != name or validator.histories is not self.proofs
                    or type(validator.parent_by_chain) is not dict
                    or validator.parent_by_chain != self.parents):
                return None
        if self.proofs.get(self.genesis.chain) is not self.history:
            return None
        history = self.proofs[chain]
        if sequence != history.sequence + 1:
            return None
        return chain, history

    def install_proof_orders(self, records, genesis_by_chain, initial_states):
        target = self._scoped_target(records, genesis_by_chain)
        if target is None:
            self.atomic_import_counters["fallback"] += 1
            return super().install_proof_orders(records, genesis_by_chain, initial_states)
        self.atomic_import_counters["attempted"] += 1
        chain, history = target
        machine = history.machine
        # Pin every other verified history. A normal LedgerValidator only reads
        # those histories through pure accessors; no external callback is allowed.
        isolated = dict(self.proofs)
        memo = {id(self.proofs): isolated}
        memo.update({id(other): other for other in self.proofs.values() if other is not history})
        try:
            candidate = deepcopy(history, memo)
            isolated[chain] = candidate
            if machine._application_validator is not None:
                candidate.machine._application_validator = LedgerValidator(chain, isolated, self.parents)
            sandbox = object.__new__(Stage2Adapter)
            sandbox.__dict__ = self.__dict__.copy()
            sandbox.proofs = isolated
            Stage2Adapter._install_proof_orders(sandbox, records, genesis_by_chain, initial_states)

            # Retain public history/machine/validator/map/root/registry aliases.
            # Prepare every allocation before installing either dictionary.
            machine_state = machine.__dict__.copy()
            machine_state.update({name: candidate.machine.__dict__[name] for name in _MACHINE_MUTABLE})
            history_state = history.__dict__.copy()
            history_state.update({name: candidate.__dict__[name] for name in _HISTORY_MUTABLE})
            self.atomic_import_counters["committed"] += 1
        except _IMPORT_ERRORS as exc:
            self.atomic_import_counters["rejected"] += 1
            if isinstance(exc, ProtocolRejected):
                raise
            raise ProtocolRejected("malformed dependency proof batch") from exc
        # No validation, callbacks, copying, serialization or allocation follows
        # the first swap. Runtime callers serialize this synchronous operation.
        object.__setattr__(machine, "__dict__", machine_state)
        object.__setattr__(history, "__dict__", history_state)


_KERNEL_DESCRIPTORS += ((AtomicProofAdapter, tuple(vars(AtomicProofAdapter).items())),)
