"""Invocation-local elimination of a structurally impossible key trial.

The historical validator still reconstructs and compares the entire transition.
Only a key-only candidate whose canonical anchors cannot match the requested
anchors is avoided. Checkpoint, key, export and receipt authentication remains
ordinary fresh validation; no result survives the current invocation.
"""
from __future__ import annotations

from collections import Counter
from types import FunctionType

from .. import continuity, keys, validation as historical
from ..common import ProtocolRejected, canonical
from ..continuity import ContinuityLedger
from ..validation import LedgerValidator


_ORDINARY_CALL = LedgerValidator.__call__
_VALIDATOR_FIELDS = frozenset({"chain", "histories", "parent_by_chain",
    "anchor_trial_counters"})
_DESCRIPTORS = tuple((cls, tuple((name, value) for name, value in vars(cls).items()
    if name != "__slotnames__")) for cls in (LedgerValidator, ContinuityLedger))
_FUNCTIONS = ((continuity, "_copy", continuity._copy),
    (historical, "canonical", historical.canonical),
    (keys, "apply_operations", keys.apply_operations),
    (keys, "verify_operation", keys.verify_operation),
    (keys, "deepcopy", keys.deepcopy),
    (keys, "canonical", keys.canonical),
    (keys, "isfinite", keys.isfinite),
    (keys, "sha256", keys.sha256))


def _ordinary_kernel():
    if (historical.ContinuityLedger is not ContinuityLedger
            or continuity.ContinuityLedger is not ContinuityLedger):
        return False
    for cls, expected in _DESCRIPTORS:
        current = vars(cls)
        annotation = current.get("__slotnames__")
        if "__slotnames__" in current and (type(annotation) is not list or annotation):
            return False
        if (len(current) - ("__slotnames__" in current) != len(expected)
                or any(current.get(name) is not value for name, value in expected)):
            return False
    return all(getattr(module, name, None) is function
        for module, name, function in _FUNCTIONS)


def _plain_json(value):
    """Custom containers/callbacks retain their original evaluation path."""
    pending = [value]
    seen = set()
    while pending:
        item = pending.pop()
        if type(item) in (dict, list):
            if id(item) in seen:
                # This also conservatively excludes shared mutable aliases.
                return False
            seen.add(id(item))
            if type(item) is dict:
                if any(type(key) not in (str, int, float, bool, type(None)) for key in item):
                    return False
                pending.extend(item.values())
            else:
                pending.extend(item)
        elif type(item) not in (str, int, float, bool, type(None)):
            return False
    return True


class _AnchorTrialLedger(ContinuityLedger):
    def __init__(self, chain, state, *, proposed, counters):
        super().__init__(chain, state)
        self._requested = proposed
        self._trial_counters = counters

    def candidate_operations(self, operations):
        requested = self._requested
        if (type(requested) is dict and type(requested.get("anchors")) is dict
                and _plain_json(requested["anchors"]) and _plain_json(operations)):
            # Key insertion never writes anchors. Canonical bytes deliberately
            # preserve the original numeric and JSON object-key semantics.
            if canonical(requested["anchors"]) != canonical(self._state["anchors"]):
                self._trial_counters["key_trials_avoided"] += 1
                raise ProtocolRejected("key-only trial cannot change checkpoint anchors")
        self._trial_counters["ordinary_key_trials"] += 1
        return super().candidate_operations(operations)


class AnchorTrialLedgerValidator(LedgerValidator):
    """Same accepted states, with unsigned per-adapter code-path counters."""
    def __init__(self, chain, histories, parent_by_chain, *, counters=None):
        super().__init__(chain, histories, parent_by_chain)
        if counters is not None and type(counters) is not Counter:
            raise ProtocolRejected("anchor trial counters must be an ordinary Counter")
        self.anchor_trial_counters = Counter() if counters is None else counters

    def __call__(self, previous, proposed):
        if (type(self) is not AnchorTrialLedgerValidator
                or set(vars(self)) != _VALIDATOR_FIELDS
                or type(self.anchor_trial_counters) is not Counter
                or not _ordinary_kernel()):
            if type(getattr(self, "anchor_trial_counters", None)) is Counter:
                self.anchor_trial_counters["kernel_fallback_calls"] += 1
            return LedgerValidator.__call__(self, previous, proposed)
        self.anchor_trial_counters["guarded_validation_calls"] += 1

        def ledger_factory(chain, state):
            return _AnchorTrialLedger(chain, state, proposed=proposed,
                counters=self.anchor_trial_counters)

        # Preserve every branch of the original validity routine, including
        # batch witnesses, canonical no-ops and the final full-state comparison.
        guarded = FunctionType(_ORDINARY_CALL.__code__, dict(
            _ORDINARY_CALL.__globals__, ContinuityLedger=ledger_factory),
            _ORDINARY_CALL.__name__, _ORDINARY_CALL.__defaults__, _ORDINARY_CALL.__closure__)
        guarded.__kwdefaults__ = _ORDINARY_CALL.__kwdefaults__
        return guarded(self, previous, proposed)


_DESCRIPTORS += tuple((cls, tuple(vars(cls).items()))
    for cls in (_AnchorTrialLedger, AnchorTrialLedgerValidator))
