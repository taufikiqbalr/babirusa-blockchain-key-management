"""Opt-in compact receipt generation around the ordinary durable intent queue."""
from abobft.common import Certificate, ProtocolRejected, canonical
from abobft.continuity import ContinuityLedger
from abobft.stage3.intents import IntentService


class CompactIntentService(IntentService):
    def __init__(self, runtime, config=None, *, compact_receipts=False):
        if type(compact_receipts) is not bool:
            raise ValueError("compact_receipts must be boolean")
        self._compact_receipts = compact_receipts
        super().__init__(runtime, config)

    @property
    def compact_receipts(self):
        return self._compact_receipts

    def _candidate(self, intent):
        if not self.compact_receipts or intent.get("kind") != "parent_receipt":
            return super()._candidate(intent)
        from .receipts import candidate_compact_parent_receipt
        adapter = self.runtime.adapter
        certificate = Certificate.from_dict(intent["parent_order"])
        parent = certificate.body.get("chain")
        if adapter.parents.get(adapter.active.chain) != parent:
            raise ProtocolRejected("receipt did not come from the authorized parent")
        history = adapter.proofs.get(parent)
        if history is None:
            raise ProtocolRejected("parent receipt evidence is unavailable")
        ledger = ContinuityLedger(adapter.active.chain, adapter.machine.application_state)
        state = ledger.snapshot()
        candidate = candidate_compact_parent_receipt(
            ledger, certificate, history, intent["checkpoint_digest"])
        return None if canonical(candidate) == canonical(state) else {"type": "APPLY", "state": candidate}
