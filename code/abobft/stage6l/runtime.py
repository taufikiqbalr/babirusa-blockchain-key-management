"""Fresh per-call durable prefix hints on the existing relay RPC only."""
from time import process_time_ns

from abobft.common import ProtocolRejected
from abobft.stage2.tcp import RPCRejected
from abobft.stage6j.runtime import HistoryWorkRuntime
from .proofs import build_known_prefixes


class FrontierRuntime(HistoryWorkRuntime):
    def __init__(self, *args, receipt_suffix=False, **kwargs):
        if type(receipt_suffix) is not bool:
            raise ProtocolRejected('receipt_suffix must be explicitly boolean')
        self.receipt_suffix = receipt_suffix
        super().__init__(*args, **kwargs)

    async def call_peer(self, peer, request):
        if not self.receipt_suffix or type(request) is not dict or request.get('op') != 'relay_checkpoint':
            return await super().call_peer(peer, request)
        async with self.lock:
            if self.fatal_error is not None or self.stop_event.is_set():
                raise ProtocolRejected('node stopped; no durable prefix advertised')
            started = process_time_ns()
            book, journal = self.evidence_book, self.proof_journal
            known = None
            if (book is not None and journal is not None and getattr(book, 'journal', None) is journal
                    and getattr(book, 'adapter', None) is self.adapter
                    and getattr(book, 'replica', None) is self.replica
                    and self.adapter.proofs.get(self.adapter.history.chain) is self.adapter.history):
                known = build_known_prefixes(self.adapter.proofs, book.genesis, self.adapter.registry)
            self.recovery_counters['receipt_suffix_frontier_cpu_ns'] += process_time_ns() - started
            if known is None:
                self.recovery_counters['receipt_suffix_unavailable_frontiers'] += 1
                outgoing = request
            else:
                outgoing = {**request, 'known_prefixes': known}
                self.recovery_counters['receipt_suffix_hinted_calls'] += 1
                self.recovery_counters['receipt_suffix_advertised_chains'] += len(known['chains'])
        # No network wait owns the runtime lock. No peer capability is retained.
        try:
            return await super().call_peer(peer, outgoing)
        except RPCRejected as exc:
            if known is None or str(exc) != 'invalid autonomous checkpoint RPC':
                raise
            self.recovery_counters['receipt_suffix_unhinted_compatibility_retries'] += 1
            return await super().call_peer(peer, request)
