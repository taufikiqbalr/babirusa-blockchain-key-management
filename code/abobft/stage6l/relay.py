"""Receipt-only proof suffixes after the unchanged ordinary relay checks."""
from abobft.common import ProtocolRejected
from abobft.stage6k.relay import AncestryRelayService
from .proofs import select_receipt_suffix


class FrontierRelayService(AncestryRelayService):
    def __init__(self, runtime, config=None, **kwargs):
        values = (config or {}).get('stage6l', {})
        if type(values) is not dict or type(values.get('receipt_suffix', False)) is not bool:
            raise ProtocolRejected('receipt_suffix must be explicitly boolean')
        self.receipt_suffix = values.get('receipt_suffix', False)
        super().__init__(runtime, config, **kwargs)

    async def dispatch(self, request):
        if type(request) is not dict or request.get('op') != 'relay_checkpoint' or 'known_prefixes' not in request:
            return await super().dispatch(request)
        known = request['known_prefixes']
        ordinary = {key: value for key, value in request.items() if key != 'known_prefixes'}
        # Supporting metadata is independent of whether this peer sends hints.
        # The ordinary full export still executes before selection.
        response = await super().dispatch(ordinary)
        self.counters['receipt_suffix_requests'] += 1
        if type(response) is not dict or response.get('pending') is not False or 'records' not in response:
            self.counters['receipt_suffix_pending_responses'] += 1
            return response
        async with self.runtime.lock:
            book = getattr(self.runtime, 'evidence_book', None)
            roots = getattr(book, 'genesis', None)
            selection = select_receipt_suffix(response['records'], known, self.runtime.adapter.proofs,
                roots, self.runtime.adapter.registry)
            for name, value in selection['stats'].items():
                self.counters['receipt_suffix_' + name] += value
        # parent_order and every other ordinary response field remain exact.
        return {**response, 'records': selection['records']}
