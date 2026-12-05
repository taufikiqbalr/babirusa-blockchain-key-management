"""Same bounded M negotiation, with fresh receipt frontier ladders per send."""
from types import FunctionType

from abobft.common import ProtocolRejected
from abobft.stage6m.runtime import NegotiatedRuntime
from .proofs import durable_ladder


class FrontierLadderRuntime(NegotiatedRuntime):
    def __init__(self, *args, receipt_frontier_ladder=False, **kwargs):
        if type(receipt_frontier_ladder) is not bool:
            raise ProtocolRejected("receipt_frontier_ladder must be explicitly boolean")
        self.receipt_frontier_ladder = receipt_frontier_ladder
        super().__init__(*args, **kwargs)

    async def _request_suffix_send(self, peer, request):
        if not self.receipt_frontier_ladder:
            return await super()._request_suffix_send(peer, request)
        return await _LADDER_SEND(self, peer, request)

    async def call_peer(self, peer, request):
        if (not self.receipt_frontier_ladder or not self.receipt_suffix
                or type(request) is not dict or request.get("op") != "relay_checkpoint"):
            return await super().call_peer(peer, request)
        if self.request_suffix and type(request.get("records")) is list and not request["records"]:
            # M's one challenge and suffix followup call the overridden sender.
            return await super().call_peer(peer, request)
        # Nonempty conservative proof fallbacks and M-disabled probes use the
        # same guarded sender, with no new negotiation or compatibility loop.
        return await self._request_suffix_send(peer, request)


_base = NegotiatedRuntime._request_suffix_send
_LADDER_SEND = FunctionType(_base.__code__, dict(_base.__globals__, durable_prefixes=durable_ladder),
    _base.__name__, _base.__defaults__, _base.__closure__)
_LADDER_SEND.__kwdefaults__ = dict(_base.__kwdefaults__ or {})
