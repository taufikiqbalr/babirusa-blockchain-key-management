"""Durable sequential PBFT-style voting with authenticated view-change evidence.

This bounded prototype deliberately has one in-flight log position. Every
replica owns exactly one private key. Quorum objects consist of independently
received signed envelopes; no controller has a quorum-signing API.
"""
from __future__ import annotations

from copy import deepcopy
from typing import Any

from abobft.common import (Certificate, ProtocolRejected, Vote, canonical, digest,
                          sign_vote, validate_registry, verify_certificate)
from .storage import DurableStore
from .wire import sign_message, verify_message

Outbound = tuple[str, dict]


class Replica:
    def __init__(self, node_id, private_key, registry, adapter, db_path, *, before_replay=None, participants=None):
        self.node_id = node_id
        self.key = private_key
        self.registry = validate_registry(registry)
        self.participants = tuple(sorted(self.registry if participants is None else participants))
        if (not self.participants or len(set(self.participants)) != len(self.participants)
                or not set(self.participants) <= set(self.registry)
                or node_id not in self.participants
                or not set(adapter.active.members) <= set(self.participants)):
            raise ProtocolRejected("invalid chain transport participant set")
        self.adapter = adapter
        if node_id not in self.registry:
            raise ProtocolRejected("replica identity is not admitted")
        # Verify that the only supplied key belongs to this process identity.
        verify_message(sign_message("IDENTITY", {}, node_id, private_key), self.registry)
        self.store = DurableStore(db_path, dict(node=node_id, registry=self.registry,
            participants=list(self.participants), genesis=adapter.history.genesis.digest if hasattr(adapter.history, 'genesis') else adapter.active.digest,
            initial_state=digest(getattr(adapter, "initial_state", {})),
            validity_policy=dict(ledger=getattr(adapter, "ledger", False), parents=getattr(adapter, "parents", {}))))
        self.state = self.store.load() or dict(slots={}, history=[], future=[], requests={})
        self._out: list[Outbound] = []
        # Reconstruct exclusively through certificate verification, never trust a
        # serialized application's claimed state.
        for record in self.state["history"]:
            if before_replay is not None:
                before_replay(self.adapter)
            self.adapter.apply_order(Certificate.from_dict(record))
        if before_replay is not None:
            before_replay(self.adapter)
        self.store.persist(self.state)

    def _validate_order(self, value):
        self.adapter.validate_order(value)
        command = value["command"]
        if command.get("type") == "PREPARE" and not set(command["candidate"]["members"]) <= set(self.participants):
            raise ProtocolRejected("incoming committee lacks local transport participants")

    def _config(self):
        return self.adapter.active

    def _ctx(self, view=None):
        config = self._config()
        body = dict(chain=config.chain, epoch=config.epoch,
                    configuration=config.digest, sequence=self.adapter.sequence + 1)
        if view is not None:
            body["view"] = view
        return body

    def _slot_key(self):
        return f"{self._config().digest}:{self.adapter.sequence + 1}"

    def _slot(self):
        key = self._slot_key()
        if key not in self.state["slots"]:
            self.state["slots"][key] = dict(view=0, proposals={}, prepares={}, commits={},
                prepare_sent={}, commit_sent={}, proposal_sent={}, prepared=None,
                commit_qc=None, order_lock=None, order_sent=False, order_votes={},
                view_changes={}, new_views={}, vc_sent={}, request=None)
        return self.state["slots"][key]

    def leader(self, view=None):
        config = self._config()
        if view is None:
            view = self._slot()["view"]
        offset = config.members.index(config.leader)
        return config.members[(offset + view) % len(config.members)]

    def _check_context(self, body, *, view=True):
        expected = self._ctx()
        if any(type(body.get(k)) is not type(value) or body.get(k) != value
               for k, value in expected.items()):
            raise ProtocolRejected("BFT message does not extend the current configuration and position")
        if view and (type(body.get("view")) is not int or body["view"] < 0):
            raise ProtocolRejected("invalid BFT view")

    def _signed_member(self, message, kind=None):
        body = verify_message(message, self.registry)
        if kind is not None and message["kind"] != kind:
            raise ProtocolRejected("wrong quorum evidence kind")
        if message["sender"] not in self._config().members:
            raise ProtocolRejected("BFT voter is not in the active committee")
        return body

    def _emit(self, kind, body, *, self_handle=True):
        message = sign_message(kind, body, self.node_id, self.key)
        # Observers receive the signed protocol traffic and complete ORDERs.
        self._out.extend((node, message) for node in self.participants if node != self.node_id)
        if self_handle:
            self._handle(message)
        return message

    def _finish(self):
        result = self._out
        # Atomic state and outbox persistence precedes delivery to the caller.
        self.store.persist(self.state, result)
        self._out = []
        return result

    def propose(self, command):
        """Broadcast an authenticated request; the current leader proposes it."""
        if self.node_id not in self._config().members:
            raise ProtocolRejected("inactive observer cannot submit a consensus request")
        if not isinstance(command, dict):
            raise ProtocolRejected("application command must be an object")
        if self._slot()["request"] is not None and self._slot()["request"] != command:
            raise ProtocolRejected("another application command is already pending")
        value = dict(self._ctx(), previous=self.adapter.log_head, command=command)
        self._validate_order(value)
        if command.get("type") == "PREPARE" and not set(command["candidate"]["members"]) <= set(self.participants):
            raise ProtocolRejected("incoming committee lacks local transport participants")
        body = dict(self._ctx(), command=command)
        self._emit("REQUEST", body)
        return self._finish()

    def receive(self, message):
        """Process one authenticated envelope and return durable outbound traffic."""
        verify_message(message, self.registry)
        if message["kind"] not in {"REQUEST", "PREPREPARE", "PREPARE", "COMMIT",
                "VIEW_CHANGE", "NEW_VIEW", "ORDER_VOTE", "ORDER_CERT"}:
            raise ProtocolRejected("unknown BFT message kind")
        body = message["body"]
        # Validate the outer shape before looking through attacker-controlled
        # nested containers. Invalid signed JSON must not crash the runtime.
        if message["kind"] == "ORDER_CERT":
            if set(body) != {"certificate", "commit_qc"}:
                raise ProtocolRejected("invalid ORDER_CERT fields")
            position_body = Certificate.from_dict(body["certificate"]).body
        elif message["kind"] == "ORDER_VOTE":
            if set(body) != {"order", "vote", "commit_qc"} or not isinstance(body["order"], dict):
                raise ProtocolRejected("invalid ORDER_VOTE fields")
            position_body = body["order"]
        else:
            position_body = body
        # Messages from other chains have no authority here. They are not a
        # cross-chain proof-installation or ordering interface.
        chain = position_body.get("chain")
        if chain != self._config().chain:
            raise ProtocolRejected("BFT envelope targets another chain")
        sequence = position_body.get("sequence")
        if type(sequence) is not int:
            raise ProtocolRejected("BFT envelope has no valid position")
        if sequence <= self.adapter.sequence:
            # Historical ORDER certificates still need cryptographic and content
            # verification; stale votes cannot affect the next position.
            if message["kind"] == "ORDER_CERT":
                self.adapter.apply_order(Certificate.from_dict(body["certificate"]))
            return self._finish()
        if sequence > self.adapter.sequence + 1:
            if sequence > self.adapter.sequence + 32:
                raise ProtocolRejected("future position exceeds bounded receive window")
            identity = digest(message)
            if all(digest(m) != identity for m in self.state["future"]):
                if len(self.state["future"]) >= 4096:
                    raise ProtocolRejected("future-message buffer is full")
                self.state["future"].append(deepcopy(message))
            return self._finish()
        before = deepcopy(self.state)
        try:
            self._handle(message)
        except Exception:
            self.state = before
            self._out = []
            raise
        return self._finish()

    def timeout(self):
        """Request a higher view only when this replica has unfinished work."""
        slot = self._slot()
        if self.node_id not in self._config().members or not self.status()["pending"]:
            return self._finish()
        self._begin_view(slot["view"] + 1)
        return self._finish()

    def _handle(self, message):
        kind = message["kind"]
        handlers = {"REQUEST": self._request, "PREPREPARE": self._preprepare,
                    "PREPARE": self._prepare, "COMMIT": self._commit,
                    "VIEW_CHANGE": self._view_change, "NEW_VIEW": self._new_view,
                    "ORDER_VOTE": self._order_vote, "ORDER_CERT": self._order_cert}
        if kind not in handlers:
            raise ProtocolRejected("unknown BFT message kind")
        handlers[kind](message)

    def _request(self, message):
        body = self._signed_member(message, "REQUEST")
        self._check_context(body, view=False)
        if set(body) != set(self._ctx()) | {"command"}:
            raise ProtocolRejected("invalid request fields")
        value = dict(self._ctx(), previous=self.adapter.log_head, command=body["command"])
        self._validate_order(value)
        slot = self._slot()
        if slot["request"] is not None and slot["request"] != body["command"]:
            # This first-stage network executor deliberately serializes clients.
            raise ProtocolRejected("another application command is already pending")
        slot["request"] = deepcopy(body["command"])
        self._maybe_propose()

    def _maybe_propose(self):
        slot = self._slot()
        view = slot["view"]
        if self.node_id != self.leader(view) or str(view) in slot["proposal_sent"]:
            return
        selected = None
        if view:
            newview = slot["new_views"].get(str(view))
            if newview is None:
                return
            selected = newview["body"]["selected"]
        if selected is None:
            if slot["request"] is None:
                return
            selected = dict(self._ctx(), previous=self.adapter.log_head,
                            command=deepcopy(slot["request"]))
        self._validate_order(selected)
        slot["proposal_sent"][str(view)] = digest(selected)
        self._emit("PREPREPARE", dict(self._ctx(view), value=selected))

    def _preprepare(self, message):
        body = self._signed_member(message, "PREPREPARE")
        self._check_context(body)
        if set(body) != set(self._ctx(0)) | {"value"}:
            raise ProtocolRejected("invalid PREPREPARE fields")
        view = body["view"]
        if message["sender"] != self.leader(view):
            raise ProtocolRejected("PREPREPARE sender is not this view's leader")
        slot = self._slot()
        if view != slot["view"]:
            if view < slot["view"]:
                return
            raise ProtocolRejected("PREPREPARE arrived before an authorized NEW_VIEW")
        value = body["value"]
        self._validate_order(value)
        if view:
            newview = slot["new_views"].get(str(view))
            if newview is None:
                raise ProtocolRejected("view lacks quorum-backed NEW_VIEW")
            selected = newview["body"]["selected"]
            if selected is not None and selected != value:
                raise ProtocolRejected("proposal ignores highest prepared NEW_VIEW value")
        if slot["order_lock"] is not None and slot["order_lock"] != value:
            raise ProtocolRejected("proposal conflicts with a durable committed ORDER lock")
        previous = slot["proposals"].get(str(view))
        if previous is not None and previous["body"]["value"] != value:
            raise ProtocolRejected("leader equivocated within one view")
        slot["proposals"][str(view)] = deepcopy(message)
        if self.node_id in self._config().members and str(view) not in slot["prepare_sent"]:
            slot["prepare_sent"][str(view)] = digest(value)
            self._emit("PREPARE", dict(self._ctx(view), value=value))
        self._maybe_prepared(view)

    def _prepare(self, message):
        body = self._signed_member(message, "PREPARE")
        self._check_context(body)
        if set(body) != set(self._ctx(0)) | {"value"}:
            raise ProtocolRejected("invalid PREPARE fields")
        self._validate_order(body["value"])
        slot = self._slot()
        view = body["view"]
        if view < slot["view"]:
            return
        votes = slot["prepares"].setdefault(str(view), {})
        previous = votes.get(message["sender"])
        if previous is not None and previous["body"]["value"] != body["value"]:
            raise ProtocolRejected("voter equivocated in PREPARE")
        votes[message["sender"]] = deepcopy(message)
        if view == slot["view"]:
            self._maybe_prepared(view)

    def _maybe_prepared(self, view):
        slot = self._slot()
        proposal = slot["proposals"].get(str(view))
        if proposal is None:
            return
        value = proposal["body"]["value"]
        votes = [m for m in slot["prepares"].get(str(view), {}).values()
                 if m["body"]["value"] == value]
        if len(votes) < self._config().quorum:
            return
        qc = dict(proposal=proposal, prepares=sorted(votes, key=lambda m: m["sender"]))
        self._verify_prepared(qc)
        if slot["prepared"] is None or view >= slot["prepared"]["proposal"]["body"]["view"]:
            slot["prepared"] = deepcopy(qc)
        if self.node_id in self._config().members and str(view) not in slot["commit_sent"]:
            slot["commit_sent"][str(view)] = digest(value)
            self._emit("COMMIT", dict(self._ctx(view), value=value))
        self._maybe_committed(view)

    def _commit(self, message):
        body = self._signed_member(message, "COMMIT")
        self._check_context(body)
        if set(body) != set(self._ctx(0)) | {"value"}:
            raise ProtocolRejected("invalid COMMIT fields")
        self._validate_order(body["value"])
        slot = self._slot()
        view = body["view"]
        if view < slot["view"]:
            return
        votes = slot["commits"].setdefault(str(view), {})
        previous = votes.get(message["sender"])
        if previous is not None and previous["body"]["value"] != body["value"]:
            raise ProtocolRejected("voter equivocated in COMMIT")
        votes[message["sender"]] = deepcopy(message)
        if view == slot["view"]:
            self._maybe_committed(view)

    def _maybe_committed(self, view):
        slot = self._slot()
        prepared = slot["prepared"]
        if prepared is None or prepared["proposal"]["body"]["view"] != view:
            return
        value = prepared["proposal"]["body"]["value"]
        votes = [m for m in slot["commits"].get(str(view), {}).values()
                 if m["body"]["value"] == value]
        if len(votes) < self._config().quorum:
            return
        qc = dict(prepared=prepared, commits=sorted(votes, key=lambda m: m["sender"]))
        self._verify_commit(qc)
        slot["commit_qc"] = deepcopy(qc)
        self._emit_order(value, qc)

    def _verify_prepared(self, qc):
        if not isinstance(qc, dict) or set(qc) != {"proposal", "prepares"}:
            raise ProtocolRejected("malformed prepared certificate")
        proposal = qc["proposal"]
        body = self._signed_member(proposal, "PREPREPARE")
        self._check_context(body)
        if set(body) != set(self._ctx(0)) | {"value"} or proposal["sender"] != self.leader(body["view"]):
            raise ProtocolRejected("invalid prepared proposal")
        self._validate_order(body["value"])
        messages = qc["prepares"]
        if not isinstance(messages, list):
            raise ProtocolRejected("prepared votes must be a list")
        senders = []
        for message in messages:
            other = self._signed_member(message, "PREPARE")
            if other != body:
                raise ProtocolRejected("prepared votes do not bind one view and value")
            senders.append(message["sender"])
        if len(senders) != len(set(senders)) or len(senders) < self._config().quorum:
            raise ProtocolRejected("prepared certificate lacks distinct quorum")
        return body

    def _verify_commit(self, qc):
        if not isinstance(qc, dict) or set(qc) != {"prepared", "commits"}:
            raise ProtocolRejected("malformed committed certificate")
        body = self._verify_prepared(qc["prepared"])
        if not isinstance(qc["commits"], list):
            raise ProtocolRejected("commit votes must be a list")
        senders = []
        for message in qc["commits"]:
            other = self._signed_member(message, "COMMIT")
            if other != body:
                raise ProtocolRejected("commit votes do not bind the prepared value")
            senders.append(message["sender"])
        if len(senders) != len(set(senders)) or len(senders) < self._config().quorum:
            raise ProtocolRejected("commit certificate lacks distinct quorum")
        return body

    def _emit_order(self, value, commit_qc):
        slot = self._slot()
        if slot["order_lock"] is not None and slot["order_lock"] != value:
            raise ProtocolRejected("commit proof conflicts with durable ORDER lock")
        slot["order_lock"] = deepcopy(value)
        if self.node_id not in self._config().members or slot["order_sent"]:
            return
        slot["order_sent"] = True
        vote = sign_vote("ORDER", value, self.node_id, self.key)
        self._emit("ORDER_VOTE", dict(order=value, vote=vote.to_dict(), commit_qc=commit_qc))

    def _order_vote(self, message):
        body = self._signed_member(message, "ORDER_VOTE")
        if set(body) != {"order", "vote", "commit_qc"}:
            raise ProtocolRejected("invalid ORDER_VOTE fields")
        checked = self._verify_commit(body["commit_qc"])
        if checked["value"] != body["order"]:
            raise ProtocolRejected("ORDER vote differs from commit certificate")
        if not isinstance(body["vote"], dict) or set(body["vote"]) != {"node", "signature"}:
            raise ProtocolRejected("invalid stable ORDER vote fields")
        vote = Vote(**body["vote"])
        if vote.node != message["sender"]:
            raise ProtocolRejected("ORDER vote sender mismatch")
        # Verify a single stable signature directly; phase-one quorum verifier
        # intentionally rejects a subquorum Certificate.
        from cryptography.exceptions import InvalidSignature
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
        from abobft.common import signature_message
        try:
            Ed25519PublicKey.from_public_bytes(bytes.fromhex(self.registry[vote.node])).verify(
                bytes.fromhex(vote.signature), signature_message("ORDER", body["order"]))
        except (ValueError, InvalidSignature) as exc:
            raise ProtocolRejected("invalid stable ORDER signature") from exc
        slot = self._slot()
        if slot["order_lock"] is not None and slot["order_lock"] != body["order"]:
            raise ProtocolRejected("ORDER vote conflicts with durable commit lock")
        slot["commit_qc"] = deepcopy(body["commit_qc"])
        incoming_prepared = body["commit_qc"]["prepared"]
        if slot["prepared"] is None or checked["view"] > slot["prepared"]["proposal"]["body"]["view"]:
            slot["prepared"] = deepcopy(incoming_prepared)
        slot["order_votes"][message["sender"]] = vote.to_dict()
        # Complete evidence lets an active replica catch up and sign its own
        # stable vote even if its original PREPARE packet was delayed.
        self._emit_order(body["order"], body["commit_qc"])
        # Recursive handling of our own stable signature can finalize the slot.
        if self.adapter.sequence >= body["order"]["sequence"]:
            return
        slot = self._slot()
        if len(slot["order_votes"]) >= self._config().quorum:
            votes = tuple(Vote(**v) for _, v in sorted(slot["order_votes"].items()))
            cert = Certificate("ORDER", canonical(body["order"]).decode(), votes)
            self._finalize(cert, body["commit_qc"], broadcast=True)

    def _order_cert(self, message):
        body = verify_message(message, self.registry)
        if set(body) != {"certificate", "commit_qc"}:
            raise ProtocolRejected("invalid ORDER_CERT fields")
        cert = Certificate.from_dict(body["certificate"])
        verified = self._verify_commit(body["commit_qc"])
        if verified["value"] != cert.body:
            raise ProtocolRejected("stable certificate differs from commit evidence")
        self._finalize(cert, body["commit_qc"], broadcast=False)

    def _finalize(self, cert, commit_qc, *, broadcast):
        verify_certificate(cert, self._config(), self.registry, "ORDER")
        self._validate_order(cert.body)
        slot = self._slot()
        if slot["order_lock"] is not None and slot["order_lock"] != cert.body:
            raise ProtocolRejected("finalized ORDER conflicts with durable commit lock")
        self.state["history"].append(cert.to_dict())
        # Persist the verified decision before making it visible to application
        # RPCs (including READY). A crash here replays the committed certificate.
        self.store.persist(self.state)
        self.adapter.apply_order(cert)
        if broadcast:
            self._emit("ORDER_CERT", dict(certificate=cert.to_dict(), commit_qc=commit_qc), self_handle=False)
        self._drain_future()

    def _begin_view(self, view):
        slot = self._slot()
        if view < slot["view"]:
            return
        slot["view"] = view
        if str(view) in slot["vc_sent"]:
            return
        body = dict(self._ctx(view), prepared=deepcopy(slot["prepared"]),
                    commit_qc=deepcopy(slot["commit_qc"]))
        slot["vc_sent"][str(view)] = True
        self._emit("VIEW_CHANGE", body)

    def _verify_view_change(self, message, target=None):
        body = self._signed_member(message, "VIEW_CHANGE")
        self._check_context(body)
        if set(body) != set(self._ctx(0)) | {"prepared", "commit_qc"} or body["view"] < 1:
            raise ProtocolRejected("invalid VIEW_CHANGE fields")
        if target is not None and body["view"] != target:
            raise ProtocolRejected("mixed target views in NEW_VIEW")
        if body["prepared"] is not None:
            prepared = self._verify_prepared(body["prepared"])
            if prepared["view"] >= body["view"]:
                raise ProtocolRejected("prepared evidence is not older than target view")
        if body["commit_qc"] is not None:
            committed = self._verify_commit(body["commit_qc"])
            if committed["view"] >= body["view"]:
                raise ProtocolRejected("committed evidence is not older than target view")
            if body["prepared"] is None:
                raise ProtocolRejected("commit report omits its prepared evidence")
            prepared = self._verify_prepared(body["prepared"])
            if prepared["value"] != committed["value"]:
                raise ProtocolRejected("view-change prepared and commit reports conflict")
        return body

    def _view_change(self, message):
        body = self._verify_view_change(message)
        slot = self._slot()
        view = body["view"]
        if view < slot["view"]:
            return
        changes = slot["view_changes"].setdefault(str(view), {})
        old = changes.get(message["sender"])
        if old is not None and old != message:
            raise ProtocolRejected("view-change sender equivocated for one target view")
        changes[message["sender"]] = deepcopy(message)
        if (len(changes) >= self._config().fault_bound + 1 and view > slot["view"]
                and self.node_id in self._config().members):
            self._begin_view(view)
        slot = self._slot()
        changes = slot["view_changes"].get(str(view), {})
        if (len(changes) >= self._config().quorum and self.node_id == self.leader(view)
                and str(view) not in slot["new_views"]):
            reports = [m for _, m in sorted(changes.items())]
            selected = self._select_view_value(reports, view)
            # Store before self handling prevents recursive duplicate NEW_VIEW.
            newview = sign_message("NEW_VIEW", dict(self._ctx(view),
                view_changes=reports, selected=selected), self.node_id, self.key)
            slot["new_views"][str(view)] = deepcopy(newview)
            self._out.extend((node, newview) for node in self.participants if node != self.node_id)
            self._new_view(newview)

    def _select_view_value(self, reports, view):
        if not isinstance(reports, list):
            raise ProtocolRejected("NEW_VIEW reports must be a list")
        senders = []
        candidates = []
        committed_values = []
        for report in reports:
            body = self._verify_view_change(report, view)
            senders.append(report["sender"])
            if body["prepared"] is not None:
                candidates.append(self._verify_prepared(body["prepared"]))
            if body["commit_qc"] is not None:
                committed = self._verify_commit(body["commit_qc"])
                candidates.append(committed)
                committed_values.append(committed["value"])
        if len(senders) != len(set(senders)) or len(senders) < self._config().quorum:
            raise ProtocolRejected("NEW_VIEW lacks distinct signed view-change quorum")
        if not candidates:
            return None
        highest = max(row["view"] for row in candidates)
        winners = [row["value"] for row in candidates if row["view"] == highest]
        if any(value != winners[0] for value in winners):
            raise ProtocolRejected("conflicting highest prepared certificates")
        if any(value != winners[0] for value in committed_values):
            raise ProtocolRejected("highest prepared value conflicts with committed evidence")
        return deepcopy(winners[0])

    def _new_view(self, message):
        body = self._signed_member(message, "NEW_VIEW")
        self._check_context(body)
        if set(body) != set(self._ctx(0)) | {"view_changes", "selected"} or body["view"] < 1:
            raise ProtocolRejected("invalid NEW_VIEW fields")
        view = body["view"]
        if message["sender"] != self.leader(view):
            raise ProtocolRejected("NEW_VIEW sender is not the target leader")
        selected = self._select_view_value(body["view_changes"], view)
        if selected != body["selected"]:
            raise ProtocolRejected("NEW_VIEW ignores highest prepared certificate")
        slot = self._slot()
        if view < slot["view"]:
            return
        if slot["order_lock"] is not None and selected != slot["order_lock"]:
            raise ProtocolRejected("NEW_VIEW would discard a durable committed ORDER lock")
        previous = slot["new_views"].get(str(view))
        if previous is not None and previous != message:
            # Different report supersets are not accepted after this view is
            # installed; this prevents a leader replacing an installed choice.
            raise ProtocolRejected("leader equivocated in NEW_VIEW")
        slot["view"] = view
        slot["new_views"][str(view)] = deepcopy(message)
        self._maybe_propose()

    def _drain_future(self):
        # A bounded out-of-order window is needed by real TCP peers that can
        # finish one slot while a slower observer is still applying its prefix.
        while True:
            expected = self.adapter.sequence + 1
            ready = []
            remaining = []
            for message in self.state["future"]:
                body = message["body"]
                sequence = body.get("sequence", body.get("order", {}).get("sequence"))
                if message["kind"] == "ORDER_CERT":
                    sequence = body.get("certificate", {}).get("body", {}).get("sequence")
                if sequence == expected:
                    ready.append(message)
                elif sequence > self.adapter.sequence:
                    remaining.append(message)
            self.state["future"] = remaining
            if not ready:
                break
            for message in ready:
                # Future traffic is authenticated when queued and verified
                # again against the configuration installed at its position.
                try:
                    self._handle(message)
                except ProtocolRejected:
                    continue
            if self.adapter.sequence < expected:
                break

    def sync_certificates(self, records):
        """Catch up a verified stable prefix; each ORDER QC authenticates commit.

        Honest active replicas emit these phase-one signatures only after
        checking a complete prepare/commit proof. Historical QC transport need
        not retransmit that redundant proof, just as crash replay does not.
        """
        if not isinstance(records, list):
            raise ProtocolRejected("synchronization records must be a list")
        for record in records:
            cert = Certificate.from_dict(record)
            if type(cert.body.get("sequence")) is not int or cert.body["sequence"] < 1:
                raise ProtocolRejected("synchronized ORDER has no valid sequence")
            if cert.body["sequence"] <= self.adapter.sequence:
                self.adapter.apply_order(cert)
                continue
            verify_certificate(cert, self._config(), self.registry, "ORDER")
            self._validate_order(cert.body)
            slot = self._slot()
            if slot["order_lock"] is not None and slot["order_lock"] != cert.body:
                raise ProtocolRejected("synchronized ORDER conflicts with durable commit lock")
            self.state["history"].append(cert.to_dict())
            self.store.persist(self.state)
            self.adapter.apply_order(cert)
        self._drain_future()
        return self._finish()

    def persist_observer_state(self):
        """Persist reconstructed ORDER history before an external READY vote."""
        self.state["application_snapshot"] = self.adapter.export_state()
        self.store.persist(self.state)

    def history(self):
        return deepcopy(self.state["history"])

    def status(self):
        slot = self._slot()
        config = self._config()
        pending = bool(slot["request"] is not None or slot["proposals"] or
                       slot["prepared"] or slot["order_lock"] or slot["view"] > 0)
        return dict(node=self.node_id, chain=config.chain, epoch=config.epoch,
                    configuration=config.digest, sequence=self.adapter.sequence,
                    log_head=self.adapter.log_head, view=slot["view"],
                    leader=self.leader(slot["view"]), active=self.node_id in config.members,
                    pending=pending, prepared=slot["prepared"] is not None,
                    order_locked=slot["order_lock"] is not None)

    def close(self):
        self.store.close()
