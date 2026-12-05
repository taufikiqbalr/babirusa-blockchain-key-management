"""Optional fresh overlap filtering after all ordinary M/L relay semantics."""
from time import process_time_ns

from abobft.common import ProtocolRejected
from abobft.stage6l.proofs import select_receipt_suffix
from abobft.stage6m.relay import NegotiatedRelayService
from .proofs import P_LADDER_SCHEMA, ladder_tips, matching_overlap


class FrontierLadderRelayService(NegotiatedRelayService):
    def __init__(self, runtime, config=None, **kwargs):
        values = (config or {}).get("stage6p", {})
        if (type(values) is not dict
                or type(values.get("receipt_frontier_ladder", False)) is not bool):
            raise ProtocolRejected("receipt_frontier_ladder must be explicitly boolean")
        self.receipt_frontier_ladder = values.get("receipt_frontier_ladder", False)
        super().__init__(runtime, config, **kwargs)

    async def dispatch(self, request):
        if (type(request) is not dict or request.get("op") != "relay_checkpoint"
                or type(request.get("known_prefixes")) is not dict
                or request["known_prefixes"].get("schema") != P_LADDER_SCHEMA):
            return await super().dispatch(request)
        self.counters["receipt_frontier_requests"] += 1
        ladder = request["known_prefixes"]
        book = getattr(self.runtime, "evidence_book", None)
        roots = getattr(book, "genesis", None)
        tips = ladder_tips(ladder, roots)
        if tips is None:
            # Preserve the unknown v2 vector: L conservatively returns its full
            # ordinary proof, and malformed hints establish no authority.
            self.counters["receipt_frontier_invalid_vectors"] += 1
            return await super().dispatch(request)
        self.counters["receipt_frontier_valid_vectors"] += 1
        ordinary = {**request, "known_prefixes": tips}
        response = await super().dispatch(ordinary)
        if (type(response) is not dict or response.get("pending") is not False
                or "records" not in response):
            return response
        self.counters["receipt_frontier_finalized_responses"] += 1
        try:
            async with self.runtime.lock:
                if self.runtime.fatal_error is not None or self.runtime.stop_event.is_set():
                    return response
                started = process_time_ns()
                overlap = matching_overlap(ladder, self.runtime.adapter.proofs, roots,
                                            self.runtime.adapter.registry)
                self.counters["receipt_frontier_overlap_cpu_ns"] += process_time_ns() - started
                if overlap is None:
                    self.counters["receipt_frontier_postfilter_errors"] += 1
                    return response
                self.counters["receipt_frontier_lower_overlap_chains"] += sum(
                    point["sequence"] < tips["chains"][chain]["sequence"]
                    for chain, point in overlap["chains"].items())
                # Only a possible additional omission justifies a second pass.
                # This shape scan grants no authority; every omission still
                # passes the complete ordinary selector and fresh signatures.
                possible = any(type(row) is dict and row.get("chain") in overlap["chains"]
                    and type(row.get("certificate")) is dict
                    and type(row["certificate"].get("body")) is dict
                    and type(row["certificate"]["body"].get("sequence")) is int
                    and 1 <= row["certificate"]["body"]["sequence"] <= overlap["chains"][row["chain"]]["sequence"]
                    for row in response["records"]) if type(response["records"]) is list else False
                if not possible:
                    self.counters["receipt_frontier_no_additional_rows"] += 1
                    return response
                self.counters["receipt_frontier_postfilter_attempts"] += 1
                selected = select_receipt_suffix(response["records"], overlap,
                    self.runtime.adapter.proofs, roots, self.runtime.adapter.registry)
                for key, value in selected["stats"].items():
                    self.counters["receipt_frontier_additional_" + key] += value
            return {**response, "records": selected["records"]}
        except (ProtocolRejected, KeyError, TypeError, ValueError, AttributeError, IndexError):
            # An optional filter cannot turn a finalized success into failure.
            self.counters["receipt_frontier_postfilter_errors"] += 1
            return response
