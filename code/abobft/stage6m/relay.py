"""Transport-only missing-proof challenges after ordinary checkpoint rejection."""
from time import process_time_ns

from abobft.common import Certificate, Configuration, ProtocolRejected
from abobft.continuity import CheckpointUnavailable, EpochHistory
from abobft.stage6l.relay import FrontierRelayService
from .proofs import REQUEST_SUFFIX_SCHEMA, allows_suffix, checkpoint_shape, challenge_prefixes


class NegotiatedRelayService(FrontierRelayService):
    def __init__(self, runtime, config=None, **kwargs):
        values = (config or {}).get('stage6m', {})
        if type(values) is not dict or type(values.get('request_suffix', False)) is not bool:
            raise ProtocolRejected('request_suffix must be explicitly boolean')
        self.request_suffix = values.get('request_suffix', False)
        super().__init__(runtime, config, **kwargs)

    async def dispatch(self, request):
        if type(request) is not dict or request.get('op') != 'relay_checkpoint' or 'allow_proof_suffix' not in request:
            return await super().dispatch(request)
        if not allows_suffix(request['allow_proof_suffix']):
            raise ProtocolRejected('invalid request proof negotiation metadata')
        ordinary = {key: value for key, value in request.items() if key != 'allow_proof_suffix'}
        empty = type(ordinary.get('records')) is list and not ordinary['records']
        try:
            return await super().dispatch(ordinary)
        except ProtocolRejected as exc:
            if not empty or str(exc) not in {
                    'checkpoint has no verified source history',
                    'finalized source APPLY is absent from the verified prefix',
                    'checkpoint was not durably exported before transmission'}:
                raise
            self.counters['request_suffix_probe_requests'] += 1
            async with self.runtime.lock:
                if self.runtime.fatal_error is not None or self.runtime.stop_event.is_set():
                    raise ProtocolRejected('node stopped; no proof challenge issued')
                certificate = Certificate.from_dict(ordinary['checkpoint'])
                checkpoint_shape(certificate)
                source_chain = certificate.body['chain']
                if self.parents.get(source_chain) != self.chain or certificate.body['destination_chain'] != self.chain:
                    raise ProtocolRejected('checkpoint does not follow the pinned hierarchy')
                source = self.runtime.adapter.proofs.get(source_chain)
                if source is None:
                    book = getattr(self.runtime, 'evidence_book', None)
                    if book is None or source_chain not in book.genesis:
                        raise exc
                    root = book.genesis[source_chain]
                    root = root if type(root) is Configuration else Configuration.from_dict(root)
                    source = EpochHistory(root, self.runtime.adapter.registry,
                        application_state=book.initial_states[source_chain])
                try:
                    # Invalid known-config signatures/payloads stay rejection.
                    # Unknown configuration/source APPLY is precisely the proof
                    # the next ordinary request must supply and authenticate.
                    source.verify_checkpoint(certificate)
                except CheckpointUnavailable as unavailable:
                    if str(unavailable) != 'finalized source APPLY is absent from the verified prefix':
                        raise
                started = process_time_ns()
                known = challenge_prefixes(self.runtime, ordinary.get('known_prefixes'))
                self.counters['request_suffix_frontier_cpu_ns'] += process_time_ns() - started
                if known is None:
                    self.counters['request_suffix_unavailable_frontiers'] += 1
                    raise exc
                self.counters['request_suffix_challenges_sent'] += 1
            return {'schema': REQUEST_SUFFIX_SCHEMA, 'proof_required': True,
                'checkpoint_digest': certificate.digest, 'known_prefixes': known}
