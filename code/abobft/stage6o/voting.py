"""Transmit one full proposal and fresh signed digest phase commitments.

This is an encoding change to the existing sequential PBFT-style engine.
Quorums, application validity, stable ORDERs, view-change evidence and durable
locks retain their ordinary meaning.  Digest-only traffic cannot substitute
for the full authorized proposal or for any signature or application check.
"""
from collections import Counter
from copy import deepcopy
import re
from types import FunctionType, MethodType

from ..common import ProtocolRejected, canonical, digest
from ..stage2.storage import DurableStore
from ..stage2.voting import Replica
from ..stage6n.voting import EvidenceFloorReplica


FULL_SCHEMA = "abobft-full-phase/v1"
DIGEST_SCHEMA = "abobft-digest-phase/v1"


class DigestVoteReplica(EvidenceFloorReplica):
    def __init__(self, *args, digest_votes=False, scoped_receive=False,
                 active_voting_only=False, **kwargs):
        if type(digest_votes) is not bool:
            raise ProtocolRejected("digest_votes must be a boolean")
        if type(scoped_receive) is not bool:
            raise ProtocolRejected("scoped_receive must be a boolean")
        if type(active_voting_only) is not bool:
            raise ValueError("active_voting_only must be a Boolean")
        self._digest_votes = digest_votes
        self.digest_vote_counters = Counter()
        # Mirror only the unchanged Routing/Scoped constructor attributes.
        # Their exact-type ownership guard deliberately falls back for O.
        self.active_voting_only = active_voting_only
        self.routing_counters = Counter()
        self._scoped_receive = scoped_receive
        self.receive_counters = Counter()
        receive = FunctionType(Replica.receive.__code__, dict(
            Replica.receive.__globals__, deepcopy=self._receive_copy),
            Replica.receive.__name__, Replica.receive.__defaults__, Replica.receive.__closure__)
        self._scoped_receiver = MethodType(receive, self)

        def pinned_store(path, identity):
            return DurableStore(path, {**identity, "phase_vote_schema": self.phase_vote_schema})

        # Only this invocation's constructor binding changes.  The ordinary
        # identity check precedes state loading, replay and state/outbox writes.
        initialize = FunctionType(Replica.__init__.__code__, dict(
            Replica.__init__.__globals__, DurableStore=pinned_store),
            Replica.__init__.__name__, Replica.__init__.__defaults__, Replica.__init__.__closure__)
        initialize.__kwdefaults__ = dict(Replica.__init__.__kwdefaults__ or {})
        initialize(self, *args, **kwargs)

    @property
    def digest_votes(self):
        return self._digest_votes

    @property
    def phase_vote_schema(self):
        return DIGEST_SCHEMA if self.digest_votes else FULL_SCHEMA

    def _digest_body(self, full_body):
        return {**{key: value for key, value in full_body.items() if key != "value"},
                "schema": DIGEST_SCHEMA, "value_digest": digest(full_body["value"])}

    def _phase_body(self, message, kind):
        body = self._signed_member(message, kind)
        self._check_context(body)
        if (set(body) != set(self._ctx(0)) | {"schema", "value_digest"}
                or body["schema"] != DIGEST_SCHEMA
                or type(body["value_digest"]) is not str
                or re.fullmatch("[0-9a-f]{64}", body["value_digest"]) is None):
            raise ProtocolRejected("invalid digest phase vote fields")
        return body

    def _emit(self, kind, body, *, self_handle=True):
        if self.digest_votes and kind in {"PREPARE", "COMMIT"}:
            body = self._digest_body(body)
            self.digest_vote_counters["phase_emissions"] += 1
        return super()._emit(kind, body, self_handle=self_handle)

    def _prepare(self, message):
        if not self.digest_votes:
            return super()._prepare(message)
        body = self._phase_body(message, "PREPARE")
        slot, view = self._slot(), body["view"]
        if view < slot["view"]:
            return
        votes = slot["prepares"].setdefault(str(view), {})
        previous = votes.get(message["sender"])
        if previous is not None and previous["body"]["value_digest"] != body["value_digest"]:
            raise ProtocolRejected("voter equivocated in PREPARE")
        # Authenticated commitment storage is not application validation. Only
        # a full authorized proposal and fresh QC verification can make progress.
        votes[message["sender"]] = deepcopy(message)
        self.digest_vote_counters["prepare_buffers"] += 1
        if view == slot["view"]:
            self._maybe_prepared(view)

    def _maybe_prepared(self, view):
        if not self.digest_votes:
            return super()._maybe_prepared(view)
        slot = self._slot()
        proposal = slot["proposals"].get(str(view))
        if proposal is None:
            return
        value = proposal["body"]["value"]
        commitment = digest(value)
        votes = [m for m in slot["prepares"].get(str(view), {}).values()
                 if m["body"].get("value_digest") == commitment]
        if len(votes) < self._config().quorum:
            return
        qc = dict(proposal=proposal, prepares=sorted(votes, key=lambda m: m["sender"]))
        self._verify_prepared(qc)
        if slot["prepared"] is None or view >= slot["prepared"]["proposal"]["body"]["view"]:
            slot["prepared"] = deepcopy(qc)
        if self.node_id in self._config().members and str(view) not in slot["commit_sent"]:
            slot["commit_sent"][str(view)] = commitment
            self._emit("COMMIT", dict(self._ctx(view), value=value))
        self._maybe_committed(view)

    def _commit(self, message):
        if not self.digest_votes:
            return super()._commit(message)
        body = self._phase_body(message, "COMMIT")
        slot, view = self._slot(), body["view"]
        if view < slot["view"]:
            return
        votes = slot["commits"].setdefault(str(view), {})
        previous = votes.get(message["sender"])
        if previous is not None and previous["body"]["value_digest"] != body["value_digest"]:
            raise ProtocolRejected("voter equivocated in COMMIT")
        votes[message["sender"]] = deepcopy(message)
        self.digest_vote_counters["commit_buffers"] += 1
        if view == slot["view"]:
            self._maybe_committed(view)

    def _maybe_committed(self, view):
        if not self.digest_votes:
            return super()._maybe_committed(view)
        slot = self._slot()
        prepared = slot["prepared"]
        if prepared is None or prepared["proposal"]["body"]["view"] != view:
            return
        value = prepared["proposal"]["body"]["value"]
        commitment = digest(value)
        votes = [m for m in slot["commits"].get(str(view), {}).values()
                 if m["body"].get("value_digest") == commitment]
        if len(votes) < self._config().quorum:
            return
        qc = dict(prepared=prepared, commits=sorted(votes, key=lambda m: m["sender"]))
        self._verify_commit(qc)
        slot["commit_qc"] = deepcopy(qc)
        self._emit_order(value, qc)

    def _verify_prepared(self, qc):
        if not self.digest_votes:
            return super()._verify_prepared(qc)
        if not isinstance(qc, dict) or set(qc) != {"proposal", "prepares"}:
            raise ProtocolRejected("malformed prepared certificate")
        proposal = qc["proposal"]
        body = self._signed_member(proposal, "PREPREPARE")
        self._check_context(body)
        if set(body) != set(self._ctx(0)) | {"value"} or proposal["sender"] != self.leader(body["view"]):
            raise ProtocolRejected("invalid prepared proposal")
        self._validate_order(body["value"])
        if not isinstance(qc["prepares"], list):
            raise ProtocolRejected("prepared votes must be a list")
        expected, senders = canonical(self._digest_body(body)), []
        for message in qc["prepares"]:
            other = self._phase_body(message, "PREPARE")
            if canonical(other) != expected:
                raise ProtocolRejected("prepared votes do not bind one view and value digest")
            senders.append(message["sender"])
        if len(senders) != len(set(senders)) or len(senders) < self._config().quorum:
            raise ProtocolRejected("prepared certificate lacks distinct quorum")
        self.digest_vote_counters["prepared_verifications"] += 1
        return body

    def _verify_commit(self, qc):
        if not self.digest_votes:
            return super()._verify_commit(qc)
        if not isinstance(qc, dict) or set(qc) != {"prepared", "commits"}:
            raise ProtocolRejected("malformed committed certificate")
        body = self._verify_prepared(qc["prepared"])
        if not isinstance(qc["commits"], list):
            raise ProtocolRejected("commit votes must be a list")
        expected, senders = canonical(self._digest_body(body)), []
        for message in qc["commits"]:
            other = self._phase_body(message, "COMMIT")
            if canonical(other) != expected:
                raise ProtocolRejected("commit votes do not bind the prepared value digest")
            senders.append(message["sender"])
        if len(senders) != len(set(senders)) or len(senders) < self._config().quorum:
            raise ProtocolRejected("commit certificate lacks distinct quorum")
        self.digest_vote_counters["commit_verifications"] += 1
        return body
