"""Same public evidence RPC contract with an exact-semantics page builder."""
from abobft.common import ProtocolRejected
from abobft.stage6f.progress import ProgressRuntime


class HistoryWorkRuntime(ProgressRuntime):
    async def dispatch(self, request):
        if request.get("op") != "evidence" or not hasattr(self.evidence_book, "export_page"):
            return await super().dispatch(request)
        # These are the same checks and lock as Stage3Runtime's evidence path.
        # No network read, proof acceptance or cursor change occurs here.
        if self.fatal_error is not None:
            raise ProtocolRejected("node stopped after background or durable-storage failure")
        if request.get("source") in self.transport.blocked_peers:
            self.transport.counters["rejected_policy"] += 1
            raise ProtocolRejected("source omitted by research network policy")
        after, limit = request.get("after", 0), request.get("limit", 16)
        if type(after) is not int or after < 0 or type(limit) is not int or not 1 <= limit <= 64:
            raise ProtocolRejected("invalid public evidence page bounds")
        async with self.lock:
            return self.evidence_book.export_page(after, limit)
