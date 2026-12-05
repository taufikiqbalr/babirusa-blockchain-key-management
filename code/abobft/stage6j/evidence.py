"""Stateless evidence pages with the ordinary complete-stream checks.

Only the returned page is materialized. The complete stream is still scanned:
the original exporter rejects malformed or conflicting suffixes even when a
caller asks for an earlier page. This is bounded output, not bounded traversal,
and never remembers a certificate-verification result or a derived index.
"""
from __future__ import annotations

from collections import Counter
from copy import deepcopy
import json

from abobft.common import Certificate, ProtocolRejected
from abobft.stage2.voting import Replica
from abobft.stage3.evidence import EvidenceBook


_ORDINARY_HISTORY = Replica.history
_ORDINARY_EXPORT = EvidenceBook.export


class PagedEvidenceBook(EvidenceBook):
    """Keep full relay exports while optionally materializing evidence pages.

    Callers hold the ordinary runtime lock throughout this synchronous method.
    The existing peer cursor remains an offset in the same append-stable stream.
    The unsigned counters report execution paths, not accepted proof authority.
    """

    def __init__(self, *args, paged_evidence=False, **kwargs):
        if type(paged_evidence) is not bool:
            raise ProtocolRejected("paged_evidence must be a boolean")
        super().__init__(*args, **kwargs)
        self._paged_evidence = paged_evidence
        self.page_counters = Counter()

    @property
    def paged_evidence(self):
        return self._paged_evidence

    def _direct_history(self):
        """Return only the ordinary history's read-only backing list.

        ScopedReceiveReplica and RoutingReplica inherit this unchanged method.
        Extensions keep their existing full-export behavior instead of having a
        custom history or export hook silently bypassed.
        """
        if (type(self) is not PagedEvidenceBook
                or "export" in vars(self)
                or type(self).export is not _ORDINARY_EXPORT):
            return None
        try:
            if "history" in vars(self.replica):
                return None
        except TypeError:
            return None
        method = getattr(self.replica, "history", None)
        state = getattr(self.replica, "state", None)
        if (getattr(method, "__func__", None) is not _ORDINARY_HISTORY
                or getattr(method, "__self__", None) is not self.replica
                or type(state) is not dict
                or type(state.get("history")) is not list):
            return None
        return state["history"]

    def export_page(self, after, limit):
        """Return the exact ordinary export slice, cursor and complete total."""
        if type(after) is not int or after < 0 or type(limit) is not int or not 1 <= limit <= 64:
            raise ProtocolRejected("invalid public evidence page bounds")
        history = self._direct_history() if self.paged_evidence else None
        if history is None:
            self.page_counters["legacy_pages"] += 1
            records = self.export()
            if after > len(records):
                raise ProtocolRejected("evidence cursor exceeds this peer's history")
            page = records[after:after + limit]
            return {"records": page, "cursor": after + len(page), "total": len(records)}

        self.page_counters["scanned_pages"] += 1
        # Preserve the original eager JSON decoding, including errors in an
        # unreachable own-sequence group. Certificate parsing follows only the
        # same groups visited by the ordinary exporter below.
        groups = {}
        for sequence, encoded in self.connection.execute(
                "SELECT own_sequence,records FROM stage2_proof_events ORDER BY id"):
            groups.setdefault(sequence, []).extend(json.loads(encoded))

        page, seen, total = [], {}, 0

        def append(row):
            nonlocal total
            # Every visited record is parsed exactly as in the full exporter.
            # No invalid suffix or changed signer encoding is hidden by paging.
            certificate = Certificate.from_dict(row["certificate"])
            key = (row["chain"], certificate.body["sequence"])
            if key in seen:
                # Content digests ignore valid signer-subset differences. Only
                # duplicates need these digests; first occurrences retain a raw
                # reference, not another copy of their cumulative application.
                previous = Certificate.from_dict(seen[key]["certificate"])
                if previous.digest != certificate.digest:
                    raise ProtocolRejected("conflicting durable public evidence")
                return
            seen[key] = row
            if after <= total < after + limit:
                # Own rows reference live history. The caller receives only
                # independent JSON objects, never writable protocol aliases.
                page.append(deepcopy(row))
            total += 1

        for row in groups.get(0, []):
            append(row)
        for certificate in history:
            # A direct read avoids copying the entire own prefix. All retained
            # output rows are copied above before the runtime lock is released.
            body = certificate["body"]
            append({"chain": body["chain"], "certificate": certificate})
            for row in groups.get(body["sequence"], []):
                append(row)
        if after > total:
            raise ProtocolRejected("evidence cursor exceeds this peer's history")
        self.page_counters["returned_records"] += len(page)
        return {"records": page, "cursor": after + len(page), "total": total}
