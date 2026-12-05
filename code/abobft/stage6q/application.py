"""Bind the opt-in validator at every ordinary adapter construction site.

Unknown adapter ownership deliberately retains complete proof rollback. The
historical AtomicProofAdapter's exact-type fast path is not widened here.
"""
from __future__ import annotations

from collections import Counter
from types import FunctionType

from ..common import ProtocolRejected
from ..stage2.application import Stage2Adapter
from ..stage6i.application import AtomicProofAdapter
from ..validation import LedgerValidator
from .validation import AnchorTrialLedgerValidator


def _bound(method, factory):
    result = FunctionType(method.__code__, dict(method.__globals__,
        LedgerValidator=factory), method.__name__, method.__defaults__, method.__closure__)
    result.__kwdefaults__ = method.__kwdefaults__
    return result


class AnchorTrialAdapter(AtomicProofAdapter):
    def __init__(self, *args, atomic_proof_import=False, anchor_trial_guard=False, **kwargs):
        if type(anchor_trial_guard) is not bool:
            raise ProtocolRejected("anchor_trial_guard must be a boolean")
        if type(atomic_proof_import) is not bool:
            raise ProtocolRejected("atomic_proof_import must be a boolean")
        self._anchor_trial_guard = anchor_trial_guard
        self.anchor_trial_counters = Counter()
        self._atomic_proof_import = atomic_proof_import
        self.atomic_import_counters = Counter()
        _bound(Stage2Adapter.__init__, self._ledger_validator)(self, *args, **kwargs)

    @property
    def anchor_trial_guard(self):
        return self._anchor_trial_guard

    def _ledger_validator(self, chain, histories, parents):
        if not self.anchor_trial_guard:
            return LedgerValidator(chain, histories, parents)
        return AnchorTrialLedgerValidator(chain, histories, parents,
            counters=self.anchor_trial_counters)

    def validate_order(self, body):
        return _bound(Stage2Adapter.validate_order, self._ledger_validator)(self, body)

    def install_proof_orders(self, records, genesis_by_chain, initial_states):
        # This new adapter is outside the historical exact-type ownership guard.
        # Keep its documented fallback regardless of the inherited opt-in flag.
        self.atomic_import_counters["fallback"] += 1
        return _bound(Stage2Adapter.install_proof_orders, self._ledger_validator)(
            self, records, genesis_by_chain, initial_states)

    def _install_proof_orders(self, records, genesis_by_chain, initial_states):
        return _bound(Stage2Adapter._install_proof_orders, self._ledger_validator)(
            self, records, genesis_by_chain, initial_states)
