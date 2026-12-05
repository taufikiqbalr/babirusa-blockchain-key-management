"""Keep self-emitted view changes above freshly verified local evidence.

Commit catch-up can install a valid higher-view prepare/commit certificate
without installing that view's NEW_VIEW.  The local view must not be advanced
by that evidence alone, but its next VIEW_CHANGE must target a strictly later
view.  This changes that target selection only: all ordinary signed handlers,
quorum checks, ORDER locks, persistence and replay remain in force.
"""
from types import FunctionType

from ..common import ProtocolRejected, canonical
from ..stage6j.voting import ScopedReceiveReplica


class EvidenceFloorReplica(ScopedReceiveReplica):
    """Normalize local VIEW_CHANGE targets, never incoming signed reports."""

    def _begin_view(self, view):
        slot = self._slot()
        # Preserve the ordinary stale-request no-op before inspecting evidence.
        if view < slot["view"]:
            return
        if type(view) is not int or view < 0:
            raise ProtocolRejected("invalid requested BFT view")

        self.receive_counters["view_floor_checks"] += 1
        prepared = (None if slot["prepared"] is None else
                    self._verify_prepared(slot["prepared"]))
        committed = (None if slot["commit_qc"] is None else
                     self._verify_commit(slot["commit_qc"]))
        # Perform every fallible evidence check before changing the slot or
        # signing output.  The inherited VIEW_CHANGE verifier repeats them.
        if committed is not None and prepared is None:
            raise ProtocolRejected("commit report omits its prepared evidence")
        if (prepared is not None and committed is not None
                and canonical(prepared["value"]) != canonical(committed["value"])):
            raise ProtocolRejected("view-change prepared and commit reports conflict")
        if slot["order_lock"] is not None and any(
                canonical(report["value"]) != canonical(slot["order_lock"])
                for report in (prepared, committed) if report is not None):
            raise ProtocolRejected("view-change evidence conflicts with durable ORDER lock")

        target = max([view] + [report["view"] + 1
                     for report in (prepared, committed) if report is not None])
        if target != view:
            self.receive_counters["view_floor_adjustments"] += 1
        return super()._begin_view(target)

    def _supported_context(self):
        # J deliberately accepts an exact class, rather than arbitrary method
        # overrides.  Permit only this frozen, known extension while retaining
        # every original kernel, store, adapter and ownership guard.
        current = vars(EvidenceFloorReplica)
        slots = current.get("__slotnames__")
        if "__slotnames__" in current and (type(slots) is not list or slots):
            return False
        if (type(self) is not EvidenceFloorReplica
                or len(current) - ("__slotnames__" in current) != len(_DESCRIPTORS)
                or any(current.get(key) is not value for key, value in _DESCRIPTORS)):
            return False
        return _KNOWN_CONTEXT(self)


# Reuse the original guard body with its sole expected concrete class rebound.
# No handler, rollback-copy operation or mutable-layout requirement changes.
_context = ScopedReceiveReplica._supported_context
_KNOWN_CONTEXT = FunctionType(_context.__code__, dict(_context.__globals__,
    ScopedReceiveReplica=EvidenceFloorReplica), _context.__name__,
    _context.__defaults__, _context.__closure__)
_DESCRIPTORS = tuple((key, value) for key, value in vars(EvidenceFloorReplica).items()
                     if key != "__slotnames__")
