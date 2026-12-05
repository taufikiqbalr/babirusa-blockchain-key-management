"""Deterministic external validity for this prototype's ledger transitions.

Each APPLY must equal one reconstructible signed-key, checkpoint-inclusion,
export-enqueue or certified-receipt transition. An arbitrary JSON state or a
silent deletion of a finalized obligation is therefore not a valid APPLY in the
integrated prototype. Authenticated dependency histories are supplied explicitly;
obtaining and disseminating these proofs is future network-engine work.
"""
from __future__ import annotations

from .common import Certificate, ProtocolRejected, canonical
from .continuity import ContinuityLedger


class LedgerValidator:
    def __init__(self, chain: str, histories: dict, parent_by_chain: dict[str,str]):
        self.chain = chain
        self.histories = histories
        self.parent_by_chain = dict(parent_by_chain)

    def __call__(self, previous: dict, proposed: dict) -> bool:
        ledger = ContinuityLedger(self.chain, previous)
        before = ledger.snapshot()
        # A new or changed versioned witness composes existing application
        # primitives. Legacy primitives keep any prior witness unchanged.
        if (isinstance(proposed, dict) and "batch_witness" in proposed
                and ("batch_witness" not in before
                     or canonical(proposed["batch_witness"]) != canonical(before["batch_witness"]))):
            from .stage6k.batches import validate_batch_transition
            return validate_batch_transition(before, proposed, self.chain,
                self.histories, self.parent_by_chain)
        if not isinstance(proposed, dict) or set(proposed) != set(before):
            raise ProtocolRejected("APPLY must retain the exact ledger schema")
        # JSON protocol equality must distinguish true, 1 and 1.0. Python's
        # ordinary equality would let metadata mutations bypass reconstruction.
        if canonical(proposed) == canonical(before):
            return True
        for name,value in proposed.items():
            if name != "chain" and not isinstance(value,dict):
                raise ProtocolRejected("APPLY ledger maps must remain objects")
        if proposed["chain"] != self.chain:
            raise ProtocolRejected("APPLY cannot change its chain")

        # At most one primitive is ordered per APPLY. Candidate builders are
        # rerun here; a proposer cannot establish validity by claiming it used
        # one of the builders.
        candidates = []
        originals = proposed["operations"]
        added_ops = [originals[k] for k in originals.keys()-before["operations"].keys()]
        if added_ops:
            if any(not isinstance(op,dict) for op in added_ops):
                raise ProtocolRejected("original operation must be an object")
            candidates.append(lambda: ledger.candidate_operations(sorted(added_ops,
                key=lambda op:(op.get("owner_id",""),op.get("version",-1),op.get("operation_id","")))))

        added_anchors = proposed["anchors"].keys()-before["anchors"].keys()
        if len(added_anchors) == 1:
            identity = next(iter(added_anchors))
            def accept(identity=identity):
                cert = Certificate.from_dict(proposed["anchors"][identity])
                source = cert.body["chain"]
                if self.parent_by_chain.get(source) != self.chain:
                    raise ProtocolRejected("checkpoint does not follow an authorized hierarchy edge")
                return ledger.candidate_accept_checkpoint(cert,self.histories[source])
            candidates.append(accept)

        added_exports = proposed["pending_exports"].keys()-before["pending_exports"].keys()
        if len(added_exports) == 1:
            identity = next(iter(added_exports))
            def queue(identity=identity):
                cert = Certificate.from_dict(proposed["pending_exports"][identity]["checkpoint"])
                if cert.body["destination_chain"] != self.parent_by_chain.get(self.chain):
                    raise ProtocolRejected("export is not addressed to the authorized parent")
                return ledger.candidate_queue_export(cert,self.histories[self.chain])
            candidates.append(queue)

        added_receipts = proposed["receipts"].keys()-before["receipts"].keys()
        if len(added_receipts) == 1:
            identity = next(iter(added_receipts))
            def acknowledge(identity=identity):
                receipt = proposed["receipts"][identity]
                if isinstance(receipt, dict) and "schema" in receipt:
                    from .stage6g.receipts import candidate_from_receipt_reference
                    parent = receipt.get("parent_chain")
                    if self.parent_by_chain.get(self.chain) != parent:
                        raise ProtocolRejected("receipt did not come from the authorized parent")
                    return candidate_from_receipt_reference(
                        ledger, receipt, self.histories[parent], identity)
                cert = Certificate.from_dict(receipt["parent_certificate"])
                parent = cert.body["chain"]
                if self.parent_by_chain.get(self.chain) != parent:
                    raise ProtocolRejected("receipt did not come from the authorized parent")
                return ledger.candidate_parent_receipt(cert,self.histories[parent],identity)
            candidates.append(acknowledge)

        errors = []
        for candidate in candidates:
            try:
                if canonical(candidate()) == canonical(proposed):
                    return True
            except (ProtocolRejected, KeyError, TypeError, ValueError) as exc:
                errors.append(type(exc).__name__)
        raise ProtocolRejected("APPLY is not an authorized ledger transition")
