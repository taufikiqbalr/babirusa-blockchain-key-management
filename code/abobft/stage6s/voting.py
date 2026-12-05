"""Recognize current own digest phase votes in committee-only routing.

This delivery predicate does not accept an incoming message, cache validation,
or change the signing, quorum, view-change, persistence or ORDER_CERT handlers.
Unknown contexts retain the historical full fanout. As with legacy committee
routing, inactive observers lose transient commit-assistance opportunities.
"""
import re

from abobft.common import ProtocolRejected
from abobft.stage6o.voting import DIGEST_SCHEMA, DigestVoteReplica


class DigestRoutingReplica(DigestVoteReplica):
    def __init__(self, *args, digest_phase_routing=False, **kwargs):
        if type(digest_phase_routing) is not bool:
            raise ProtocolRejected("digest_phase_routing must be explicitly boolean")
        if digest_phase_routing and (kwargs.get("digest_votes", False) is not True
                                    or kwargs.get("active_voting_only", False) is not True):
            raise ProtocolRejected("digest phase routing requires digest votes and committee routing")
        self.digest_phase_routing = digest_phase_routing
        super().__init__(*args, **kwargs)

    @property
    def digest_routing_counters(self):
        # Alias the ordinary omitted-output counters; do not count repeated
        # predicate calls as distinct messages, wire traffic or saved CPU.
        return self.routing_counters

    def _routing_members(self, message):
        if (not self.digest_phase_routing or type(message) is not dict
                or message.get("kind") not in {"PREPARE", "COMMIT"}):
            return super()._routing_members(message)
        # The caller filters own output before its ordinary durable outbox
        # write. Reading the ordinary sent commitment is scheduling only; no
        # verification result or receiver knowledge is retained or inferred.
        if (not self.active_voting_only or not self.digest_votes
                or message.get("sender") != self.node_id
                or self.node_id not in self.adapter.active.members):
            return None
        body = message.get("body")
        expected = self._ctx()
        if (type(body) is not dict
                or set(body) != set(expected) | {"view", "schema", "value_digest"}
                or body["schema"] != DIGEST_SCHEMA
                or type(body["value_digest"]) is not str
                or re.fullmatch("[0-9a-f]{64}", body["value_digest"]) is None
                or any(type(body.get(key)) is not type(value) or body[key] != value
                       for key, value in expected.items())):
            return None
        slot = self.state.get("slots", {}).get(self._slot_key())
        view = body["view"]
        if (type(slot) is not dict or type(view) is not int or view < 0
                or type(slot.get("view")) is not int or slot["view"] != view):
            return None
        sent = slot.get("prepare_sent" if message["kind"] == "PREPARE" else "commit_sent")
        if type(sent) is not dict or sent.get(str(view)) != body["value_digest"]:
            return None
        return frozenset(self.adapter.active.members)
