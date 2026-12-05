"""One missing-proof challenge, fresh full export, then ordinary suffix import."""
from time import process_time_ns

from abobft.common import Certificate, ProtocolRejected
from abobft.stage2.tcp import RPCRejected
from abobft.stage6j.runtime import HistoryWorkRuntime
from abobft.stage6l.runtime import FrontierRuntime
from .proofs import REQUEST_SUFFIX_SCHEMA, decode_challenge, durable_prefixes, select_receipt_suffix


class NegotiatedRuntime(FrontierRuntime):
    def __init__(self, *args, request_suffix=False, **kwargs):
        if type(request_suffix) is not bool:
            raise ProtocolRejected('request_suffix must be explicitly boolean')
        self.request_suffix = request_suffix
        super().__init__(*args, **kwargs)

    async def _request_suffix_send(self, peer, request):
        async with self.lock:
            if self.fatal_error is not None or self.stop_event.is_set():
                raise ProtocolRejected('node stopped; request proof exchange stopped')
            outgoing = request
            if self.receipt_suffix:
                started = process_time_ns()
                known = durable_prefixes(self)
                self.recovery_counters['receipt_suffix_frontier_cpu_ns'] += process_time_ns() - started
                if known is not None:
                    outgoing = {**request, 'known_prefixes': known}
                    self.recovery_counters['receipt_suffix_hinted_calls'] += 1
                    self.recovery_counters['receipt_suffix_advertised_chains'] += len(known['chains'])
                else:
                    self.recovery_counters['receipt_suffix_unavailable_frontiers'] += 1
        try:
            # Call the ordinary transport directly: L's compatibility retry must
            # not retry a request that still carries M-only metadata.
            return await HistoryWorkRuntime.call_peer(self, peer, outgoing)
        except RPCRejected as exc:
            if str(exc) != 'invalid autonomous checkpoint RPC' or not (
                    'allow_proof_suffix' in outgoing or 'known_prefixes' in outgoing):
                raise
            async with self.lock:
                if self.fatal_error is not None or self.stop_event.is_set():
                    raise ProtocolRejected('node stopped; compatibility retry stopped')
                legacy = {key: value for key, value in request.items() if key not in {'allow_proof_suffix', 'known_prefixes'}}
                self.recovery_counters['request_suffix_legacy_retries'] += 1
            return await HistoryWorkRuntime.call_peer(self, peer, legacy)

    async def call_peer(self, peer, request):
        if not self.request_suffix or type(request) is not dict or request.get('op') != 'relay_checkpoint':
            return await super().call_peer(peer, request)
        async with self.lock:
            if self.fatal_error is not None or self.stop_event.is_set():
                raise ProtocolRejected('node stopped; request proof exchange stopped')
        if type(request.get('records')) is not list or request['records']:
            # Existing relay full-proof fallback is the one conservative retry;
            # a nonempty batch never negotiates recursively.
            return await super().call_peer(peer, request)
        ordinary = {key: value for key, value in request.items() if key != 'allow_proof_suffix'}
        outgoing = {**ordinary, 'allow_proof_suffix': {'schema': REQUEST_SUFFIX_SCHEMA}}
        self.recovery_counters['request_suffix_probe_attempts'] += 1
        response = await self._request_suffix_send(peer, outgoing)
        if type(response) is not dict or 'proof_required' not in response:
            return response
        async with self.lock:
            if self.fatal_error is not None or self.stop_event.is_set():
                raise ProtocolRejected('node stopped; request proof followup stopped')
            checkpoint = Certificate.from_dict(ordinary['checkpoint'])
            book = self.evidence_book
            roots = getattr(book, 'genesis', None)
            known = decode_challenge(response, checkpoint.digest, roots)
            self.recovery_counters['request_suffix_negotiations' if known is not None else
                'request_suffix_malformed_challenges'] += 1
            # Keep the full existing causal exporter; no index/result is stored.
            records = self.evidence_records()
            self.recovery_counters['request_suffix_full_exports'] += 1
            if known is None:
                selected = records
            else:
                choice = select_receipt_suffix(records, known, self.adapter.proofs, roots, self.adapter.registry)
                selected = choice['records']
                for name, value in choice['stats'].items():
                    self.recovery_counters['request_suffix_' + name] += value
            followup = {**ordinary, 'records': selected}
            self.recovery_counters['request_suffix_followup_calls'] += 1
        # Rechecks fail-stop state inside _send. No frontier/response survives
        # this call; no challenge is an acknowledgement or finality signal.
        try:
            result = await self._request_suffix_send(peer, followup)
            if type(result) is dict and 'proof_required' in result:
                raise RPCRejected('unexpected repeated proof negotiation')
            return result
        except RPCRejected:
            self.recovery_counters['request_suffix_negotiation_rejections'] += 1
            raise  # Ordinary relay empty-probe fallback sends full evidence once.
