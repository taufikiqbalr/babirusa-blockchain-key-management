"""Opt-in committee routing around the unchanged signed voting handlers.

Transient own envelopes for the current voting position need only reach the
active committee. Complete ORDER certificates still reach every admitted
transport participant, including incoming and retired validators. Unknown or
uncertain contexts retain the ordinary full fanout.

This changes delivery opportunities: an inactive observer no longer receives
all phase traffic and may not assemble an otherwise observer-only commit proof.
It is therefore an experimental scheduling policy, disabled by default, rather
than a claim of equivalent failure-path performance or a new quorum rule.
"""
from __future__ import annotations

from collections import Counter

from abobft.stage2.voting import Replica


class RoutingReplica(Replica):
    """Restrict only well-formed, own, current-position transient output.

    Signing, self handling, validation, the complete participant admission set
    and durable vote/outbox persistence remain the ordinary Replica methods.
    The final output filter also covers NEW_VIEW, which the ordinary handler
    appends directly instead of emitting through ``_emit``.
    """

    TRANSIENT_KINDS = frozenset({
        "REQUEST", "PREPREPARE", "PREPARE", "COMMIT", "VIEW_CHANGE",
        "NEW_VIEW", "ORDER_VOTE",
    })

    def __init__(self, *args, active_voting_only=False, **kwargs):
        if type(active_voting_only) is not bool:
            raise ValueError("active_voting_only must be a Boolean")
        self.active_voting_only = active_voting_only
        self.routing_counters = Counter()
        super().__init__(*args, **kwargs)

    def _routing_members(self, message):
        """Return current members, or None to retain ordinary full delivery.

        This is a delivery predicate, never evidence acceptance. In particular,
        it does not allocate slots, verify or reuse certificate verification,
        modify pending requests, or infer a receiver's knowledge.
        """
        if (not self.active_voting_only or not isinstance(message, dict)
                or message.get("sender") != self.node_id
                or message.get("kind") not in self.TRANSIENT_KINDS
                or self.node_id not in self.adapter.active.members):
            return None
        kind, body = message["kind"], message.get("body")
        if not isinstance(body, dict):
            return None
        expected = self._ctx()
        if kind == "ORDER_VOTE":
            if set(body) != {"order", "vote", "commit_qc"}:
                return None
            position = body["order"]
            if (not self._current_value(position, expected)
                    or not isinstance(body["vote"], dict)
                    or not isinstance(body["commit_qc"], dict)):
                return None
        else:
            additions = {
                "REQUEST": {"command"},
                "PREPREPARE": {"view", "value"},
                "PREPARE": {"view", "value"},
                "COMMIT": {"view", "value"},
                "VIEW_CHANGE": {"view", "prepared", "commit_qc"},
                "NEW_VIEW": {"view", "view_changes", "selected"},
            }[kind]
            if set(body) != set(expected) | additions:
                return None
            position = body
            if kind == "REQUEST":
                if not isinstance(body["command"], dict):
                    return None
            else:
                slot = self.state.get("slots", {}).get(self._slot_key())
                if (not isinstance(slot, dict) or type(body["view"]) is not int
                        or body["view"] < 0 or body["view"] != slot.get("view")):
                    return None
                if kind in {"PREPREPARE", "PREPARE", "COMMIT"}:
                    if not self._current_value(body["value"], expected):
                        return None
                elif kind == "VIEW_CHANGE":
                    if any(body[name] is not None and not isinstance(body[name], dict)
                           for name in ("prepared", "commit_qc")):
                        return None
                elif (not isinstance(body["view_changes"], list)
                      or body["selected"] is not None
                      and not self._current_value(body["selected"], expected)):
                    return None
        if any(type(position.get(name)) is not type(value)
               or position.get(name) != value for name, value in expected.items()):
            return None
        return frozenset(self.adapter.active.members)

    def _current_value(self, value, expected):
        return (isinstance(value, dict)
                and set(value) == set(expected) | {"previous", "command"}
                and type(value["previous"]) is str
                and value["previous"] == self.adapter.log_head
                and isinstance(value["command"], dict)
                and all(type(value.get(name)) is type(reference)
                        and value.get(name) == reference
                        for name, reference in expected.items()))

    def _route_pending_output(self):
        if not self.active_voting_only:
            return
        retained = []
        for recipient, message in self._out:
            members = self._routing_members(message)
            if members is not None and recipient not in members:
                self.routing_counters["omitted_inactive_envelopes"] += 1
                self.routing_counters["omitted_" + message["kind"]] += 1
            else:
                retained.append((recipient, message))
        self._out[:] = retained

    def _emit(self, kind, body, *, self_handle=True):
        message = super()._emit(kind, body, self_handle=self_handle)
        self._route_pending_output()
        return message

    def _finish(self):
        self._route_pending_output()
        return super()._finish()

    def routing_snapshot(self):
        return {
            "active_voting_only": self.active_voting_only,
            "counters": dict(self.routing_counters),
            "scope": "own current-position transient envelopes only; ORDER_CERT to all",
            "observer_commit_assistance_opportunity": (
                "reduced" if self.active_voting_only else "ordinary"),
        }
