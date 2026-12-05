"""Static-membership Basic HotStuff voting kernel (Yin et al., Algorithm 2).

Individual Ed25519 vote sets instantiate the quorum predicate. They are NOT
threshold signatures, and therefore do not reproduce HotStuff's linear byte or
authenticator complexity. No additional ORDER attestation is introduced.
"""
from __future__ import annotations

from copy import deepcopy
import json
import re

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from ..common import Configuration, ProtocolRejected, canonical, digest, validate_registry
from ..stage2.storage import DurableStore

KERNEL_REVISION = 2
DOMAIN = b"abobft/basic-hotstuff/v1\x00"
PHASES = ("PREPARE", "PRECOMMIT", "COMMIT")
KINDS = {"NEWVIEW", "PREPARE", "PRECOMMIT", "COMMIT", "DECIDE", "SYNC", "REQUEST", *(p+"_VOTE" for p in PHASES)}


def sign_message(kind, body, sender, key):
    if kind not in KINDS or not isinstance(body, dict):
        raise ProtocolRejected("invalid HotStuff envelope kind/body")
    body = json.loads(canonical(body))
    raw = dict(kind=kind, body=body, sender=sender)
    return dict(raw, signature=key.sign(DOMAIN+canonical(raw)).hex())


def verify_message(message, registry):
    if not isinstance(message, dict) or set(message) != {"kind", "body", "sender", "signature"}:
        raise ProtocolRejected("invalid HotStuff envelope fields")
    try:
        raw = {k: message[k] for k in ("kind", "body", "sender")}
        if raw["kind"] not in KINDS or not isinstance(raw["body"], dict):
            raise ValueError("wrong kind/body")
        signature = message["signature"]
        if not isinstance(signature, str) or not re.fullmatch(r"[0-9a-f]{128}", signature):
            raise ValueError("noncanonical signature")
        public = registry[raw["sender"]]
        Ed25519PublicKey.from_public_bytes(bytes.fromhex(public)).verify(
            bytes.fromhex(signature), DOMAIN+canonical(raw))
    except (TypeError, KeyError, ValueError, InvalidSignature) as exc:
        raise ProtocolRejected("invalid authenticated HotStuff message") from exc
    return deepcopy(raw["body"])


def validate_command(command):
    if not isinstance(command, dict) or not isinstance(command.get("command_id"), str) or not command["command_id"]:
        raise ProtocolRejected("a finite command object requires command_id")
    canonical(command)
    # Optional real key operations retain the original owner-signature check.
    # This kernel orders commands; it is not the hierarchical key-state adapter.
    if "operation" in command:
        from ..keys import verify_operation
        verify_operation(command["operation"])
        if command["command_id"] != command["operation"]["operation_id"]:
            raise ProtocolRejected("command/original-operation identity mismatch")


class BasicHotStuff:
    """One independently keyed replica; persist-before-send, fail-closed input.

    The journal contains all votes, proposals, locks, commands and decisions.
    A disk rollback, host compromise or unbounded history pruning is outside this
    prototype. `receive` and `submit` return authenticated point-to-point output;
    neither a client nor this class has any other replica's private key.
    """
    def __init__(self, node, key, configuration, registry, *, db_path=":memory:"):
        self.config = configuration if isinstance(configuration, Configuration) else Configuration.from_dict(configuration)
        self.registry = validate_registry(registry)
        if node not in self.config.members or set(self.config.members)-self.registry.keys():
            raise ProtocolRejected("HotStuff replica must be an admitted static member")
        from cryptography.hazmat.primitives import serialization
        actual = key.public_key().public_bytes(serialization.Encoding.Raw, serialization.PublicFormat.Raw).hex()
        if actual != self.registry[node]:
            raise ProtocolRejected("wrong private key for admitted HotStuff identity")
        self.node, self.key = node, key
        self.genesis_block = dict(parent=None, command=None, view=0, proposer=None)
        self.genesis = digest(dict(configuration=self.config.digest, block=self.genesis_block))
        self.genesis_qc = dict(phase="GENESIS", view=0, node=self.genesis, votes=[])
        self.store = DurableStore(db_path, dict(engine="basic_hotstuff/v1", node=node,
            configuration=self.config.to_dict(), registry=self.registry))
        self.state = self.store.load()
        if self.state is None:
            self.state = dict(view=1, prepare_qc=deepcopy(self.genesis_qc), locked_qc=deepcopy(self.genesis_qc),
                nodes={self.genesis:self.genesis_block}, accepted={}, new_views={},
                vote_log={}, received_votes={}, leader_messages={}, new_view_log={},
                committed_blocks=[self.genesis], committed_commands=[], decisions=[], pending={},
                failure_streak=0)
            self._out = []
            self._new_view_message()
            self.store.persist(self.state, self._out)
        self._out = []

    @property
    def view(self): return self.state["view"]

    def leader(self, view=None):
        view = self.view if view is None else view
        members = self.config.members
        offset = members.index(self.config.leader)
        return members[(offset+view-1) % len(members)]

    def context(self, view, **fields):
        return dict(chain=self.config.chain, configuration=self.config.digest, view=view, **fields)

    def _check_body(self, body, extra):
        if set(body) != {"chain", "configuration", "view", *extra}:
            raise ProtocolRejected("wrong HotStuff message body fields")
        if (body["chain"] != self.config.chain or body["configuration"] != self.config.digest
                or type(body["view"]) is not int or body["view"] < 1):
            raise ProtocolRejected("wrong HotStuff signing context/view")

    def _envelope(self, kind, view, **fields):
        return sign_message(kind, self.context(view, **fields), self.node, self.key)

    def _broadcast(self, envelope):
        self._out.extend((node, deepcopy(envelope)) for node in self.config.members)

    def _send(self, node, envelope): self._out.append((node, deepcopy(envelope)))

    def _branch(self, tip):
        branch, seen = [], set()
        while tip != self.genesis:
            if tip in seen or tip not in self.state["nodes"]:
                raise ProtocolRejected("unknown/cyclic HotStuff block ancestry")
            seen.add(tip)
            block = self.state["nodes"][tip]
            branch.append(deepcopy(block))
            tip = block["parent"]
        return list(reversed(branch))

    def _block_id(self, block):
        if (not isinstance(block, dict) or set(block) != {"parent", "command", "view", "proposer"}
                or not isinstance(block["parent"], str) or not re.fullmatch(r"[0-9a-f]{64}", block["parent"])
                or type(block["view"]) is not int or block["view"] < 1
                or block["proposer"] != self.leader(block["view"])):
            raise ProtocolRejected("invalid HotStuff block")
        if block["command"] is not None: validate_command(block["command"])
        return digest(dict(configuration=self.config.digest, block=block))

    def _import_branch(self, branch, tip):
        if not isinstance(branch, list) or len(branch) > 10000:
            raise ProtocolRejected("invalid/oversized HotStuff branch")
        parent, previous_view, command_ids = self.genesis, 0, {}
        for block in branch:
            block_id = self._block_id(block)
            if block["parent"] != parent or block["view"] <= previous_view:
                raise ProtocolRejected("HotStuff branch does not extend pinned genesis/increasing views")
            command = block["command"]
            if command is not None:
                cid = command["command_id"]
                if cid in command_ids:
                    raise ProtocolRejected("repeated command identity in a HotStuff branch")
                command_ids[cid] = command
            existing = self.state["nodes"].get(block_id)
            if existing is not None and existing != block:
                raise ProtocolRejected("conflicting block digest")
            self.state["nodes"][block_id] = deepcopy(block)
            parent, previous_view = block_id, block["view"]
        if parent != tip:
            raise ProtocolRejected("HotStuff branch/tip mismatch")
        return parent

    def _import_certified_branch(self, branch, qc):
        self._import_branch(branch, qc["node"])
        if qc != self.genesis_qc and self.state["nodes"][qc["node"]]["view"] != qc["view"]:
            raise ProtocolRejected("QC view does not match certified block view")

    def extends(self, descendant, ancestor):
        seen = set()
        while descendant not in seen:
            if descendant == ancestor: return True
            if descendant == self.genesis or descendant not in self.state["nodes"]: return False
            seen.add(descendant)
            descendant = self.state["nodes"][descendant]["parent"]
        return False

    def verify_qc(self, qc, *, phase=None):
        if qc == self.genesis_qc:
            if phase not in (None, "PREPARE", "GENESIS"):
                raise ProtocolRejected("genesis cannot certify an actual later phase")
            return deepcopy(qc)
        if (not isinstance(qc, dict) or set(qc) != {"phase", "view", "node", "votes"}
                or qc["phase"] not in PHASES or (phase is not None and qc["phase"] != phase)
                or type(qc["view"]) is not int or qc["view"] < 1
                or not isinstance(qc["node"], str) or not re.fullmatch(r"[0-9a-f]{64}", qc["node"])
                or not isinstance(qc["votes"], list)
                or not self.config.quorum <= len(qc["votes"]) <= len(self.config.members)):
            raise ProtocolRejected("invalid HotStuff QC fields, phase or quorum")
        senders = set()
        for vote in qc["votes"]:
            body = verify_message(vote, self.registry)
            self._check_body(body, {"node"})
            if (vote["kind"] != qc["phase"]+"_VOTE" or body["view"] != qc["view"]
                    or body["node"] != qc["node"] or vote["sender"] not in self.config.members
                    or vote["sender"] in senders):
                raise ProtocolRejected("nonmatching, unauthorized or duplicate HotStuff QC vote")
            senders.add(vote["sender"])
        return deepcopy(qc)

    def safe_node(self, node, justify):
        return self.extends(node, self.state["locked_qc"]["node"]) or justify["view"] > self.state["locked_qc"]["view"]

    def _new_view_message(self):
        view = str(self.view)
        if view not in self.state["new_view_log"]:
            qc = self.state["prepare_qc"]
            self.state["new_view_log"][view] = self._envelope("NEWVIEW", self.view,
                high_qc=qc, branch=self._branch(qc["node"]))
        self._send(self.leader(), self.state["new_view_log"][view])

    def _enter_view(self, view, *, failed=False):
        if view <= self.view: return
        self.state["view"] = view
        self.state["failure_streak"] = self.state["failure_streak"]+1 if failed else 0
        self._new_view_message()
        self._maybe_propose()

    def _atomic(self, function):
        saved = deepcopy(self.state)
        self._out = []
        try:
            function()
            self.store.persist(self.state, self._out)
            return deepcopy(self._out)
        except BaseException:
            self.state = saved
            raise
        finally:
            self._out = []

    def timeout(self):
        return self._atomic(lambda: self._enter_view(self.view+1, failed=True))

    def submit(self, command):
        validate_command(command)
        def apply():
            self._remember_request(command)
            self._broadcast(self._envelope("REQUEST", self.view, command=command))
            self._maybe_propose()
        return self._atomic(apply)

    def _remember_request(self, command):
        validate_command(command)
        cid = command["command_id"]
        known = [c for c in self.state["committed_commands"] if c["command_id"] == cid]
        if known:
            if known[0] != command: raise ProtocolRejected("conflicting committed command identity")
            return
        if cid in self.state["pending"] and self.state["pending"][cid] != command:
            raise ProtocolRejected("conflicting pending command identity")
        self.state["pending"][cid] = deepcopy(command)

    def _maybe_propose(self):
        if self.node != self.leader(): return
        slot = str(self.view)
        if self.state["leader_messages"].get(slot, {}).get("PREPARE") is not None: return
        new_views = self.state["new_views"].get(slot, {})
        if len(new_views) < self.config.quorum: return
        # The first quorum is sufficient. Additional arrivals may be retained,
        # but an existing current-view proposal is never replaced.
        high = max((r["body"]["high_qc"] for r in new_views.values()), key=lambda q:(q["view"],q["node"]))
        branch = self._branch(high["node"])
        represented = {b["command"]["command_id"] for b in branch if b["command"] is not None}
        committed = {c["command_id"] for c in self.state["committed_commands"]}
        available = sorted(set(self.state["pending"])-represented-committed)
        command = self.state["pending"][available[0]] if available else None
        if command is None and high["node"] in self.state["committed_blocks"]: return
        block = dict(parent=high["node"], command=deepcopy(command), view=self.view, proposer=self.node)
        block_id = self._block_id(block)
        self.state["nodes"][block_id] = block
        envelope = self._envelope("PREPARE", self.view, block=block, justify=high, branch=branch)
        self.state["leader_messages"].setdefault(slot, {})["PREPARE"] = envelope
        self._broadcast(envelope)

    def _vote(self, phase, node):
        slot = str(self.view)
        previous = self.state["vote_log"].setdefault(slot, {}).get(phase)
        if previous is not None:
            if previous["body"]["node"] != node:
                raise ProtocolRejected("HotStuff would double-vote in one phase/view")
            envelope = previous
        else:
            envelope = self._envelope(phase+"_VOTE", self.view, node=node)
            self.state["vote_log"][slot][phase] = envelope
        self._send(self.leader(), envelope)

    def receive(self, envelope):
        body = verify_message(envelope, self.registry)
        if envelope["sender"] not in self.config.members:
            raise ProtocolRejected("HotStuff sender is not a static member")
        def apply(): self._receive(envelope, body)
        return self._atomic(apply)

    def _receive(self, envelope, body):
        kind, sender = envelope["kind"], envelope["sender"]
        if kind == "REQUEST":
            self._check_body(body, {"command"})
            self._remember_request(body["command"])
            self._maybe_propose()
            return
        if kind == "NEWVIEW":
            self._check_body(body, {"high_qc", "branch"})
            qc = self.verify_qc(body["high_qc"], phase="PREPARE")
            if qc["view"] >= body["view"]:
                raise ProtocolRejected("NEWVIEW carries nonpreceding prepare QC")
            self._import_certified_branch(body["branch"], qc)
            if body["view"] != self.view or self.node != self.leader(): return
            group = self.state["new_views"].setdefault(str(self.view), {})
            if sender in group and group[sender] != envelope:
                raise ProtocolRejected("equivocating NEWVIEW sender")
            group[sender] = deepcopy(envelope)
            self._maybe_propose()
            return
        if kind in {"SYNC", "DECIDE"}:
            self._check_body(body, {"qc", "branch"})
            qc = self.verify_qc(body["qc"], phase="COMMIT")
            if qc["view"] != body["view"] or (kind == "DECIDE" and sender != self.leader(body["view"])):
                raise ProtocolRejected("DECIDE context/leader mismatch")
            self._import_certified_branch(body["branch"], qc)
            self._commit(qc)
            return
        if kind == "PREPARE":
            self._check_body(body, {"block", "justify", "branch"})
            if body["view"] != self.view: return
            if sender != self.leader(): raise ProtocolRejected("PREPARE is not from current leader")
            qc = self.verify_qc(body["justify"], phase="PREPARE")
            if qc["view"] >= self.view: raise ProtocolRejected("PREPARE QC must precede current view")
            self._import_certified_branch(body["branch"], qc)
            block = body["block"]
            node = self._block_id(block)
            if block["view"] != self.view or block["parent"] != qc["node"]:
                raise ProtocolRejected("PREPARE does not extend its justification")
            self.state["nodes"][node] = deepcopy(block)
            self._import_branch(body["branch"]+[block], node)
            if not self.safe_node(node, qc): raise ProtocolRejected("unsafe HotStuff proposal against lockedQC")
            if not self.extends(node, self.state["committed_blocks"][-1]):
                raise ProtocolRejected("proposal conflicts with committed prefix")
            old = self.state["accepted"].get(str(self.view))
            if old is not None and old != node: raise ProtocolRejected("same-view leader equivocation")
            self.state["accepted"][str(self.view)] = node
            self._vote("PREPARE", node)
            return
        if kind.endswith("_VOTE"):
            self._check_body(body, {"node"})
            if body["view"] != self.view: return
            if self.node != self.leader(): raise ProtocolRejected("vote delivered to nonleader")
            phase = kind[:-5]
            proposal = self.state["leader_messages"].get(str(self.view), {}).get("PREPARE")
            if proposal is None or self._block_id(proposal["body"]["block"]) != body["node"]:
                raise ProtocolRejected("vote does not match current leader proposal")
            votes = self.state["received_votes"].setdefault(str(self.view), {}).setdefault(phase, {})
            if sender in votes and votes[sender] != envelope: raise ProtocolRejected("equivocating vote sender")
            votes[sender] = deepcopy(envelope)
            next_kind = dict(PREPARE="PRECOMMIT", PRECOMMIT="COMMIT", COMMIT="DECIDE")[phase]
            if len(votes) >= self.config.quorum and next_kind not in self.state["leader_messages"][str(self.view)]:
                qc = dict(phase=phase, view=self.view, node=body["node"],
                    votes=[votes[s] for s in sorted(votes)[:self.config.quorum]])
                self.verify_qc(qc, phase=phase)
                if phase == "PREPARE" and qc["view"] > self.state["prepare_qc"]["view"]:
                    # Algorithm 2 line 13: the leader knows this QC as soon as
                    # it forms it, even before its own PRECOMMIT delivery.
                    # Persist it in the same transaction as the broadcast so
                    # timeout/restart NEWVIEW cannot report stale knowledge.
                    self.state["prepare_qc"] = deepcopy(qc)
                outgoing = self._envelope(next_kind, self.view, qc=qc, branch=self._branch(qc["node"]))
                self.state["leader_messages"][str(self.view)][next_kind] = outgoing
                self._broadcast(outgoing)
            return
        if kind in {"PRECOMMIT", "COMMIT"}:
            self._check_body(body, {"qc", "branch"})
            if body["view"] != self.view: return
            if sender != self.leader(): raise ProtocolRejected("later phase is not from current leader")
            phase = "PREPARE" if kind == "PRECOMMIT" else "PRECOMMIT"
            qc = self.verify_qc(body["qc"], phase=phase)
            if qc["view"] != self.view: raise ProtocolRejected("QC view differs from current phase")
            self._import_certified_branch(body["branch"], qc)
            votes = self.state["vote_log"].get(str(self.view), {})
            if (self.state["accepted"].get(str(self.view)) != qc["node"]
                    or phase not in votes or votes[phase]["body"]["node"] != qc["node"]):
                raise ProtocolRejected("out-of-order/nonmatching HotStuff phase")
            if kind == "PRECOMMIT":
                if qc["view"] >= self.state["prepare_qc"]["view"]: self.state["prepare_qc"] = qc
            else:
                self.state["locked_qc"] = qc
            self._vote(kind, qc["node"])
            return
        raise ProtocolRejected("unhandled HotStuff envelope")

    def _commit(self, qc):
        tip = qc["node"]
        last = self.state["committed_blocks"][-1]
        if not self.extends(tip, last):
            if self.extends(last, tip): return  # delayed already-decided ancestor
            raise ProtocolRejected("HotStuff decision conflicts with committed prefix")
        if tip == last: return
        path = self._branch(tip)
        ids = [self._block_id(b) for b in path]
        old = set(self.state["committed_blocks"])
        new_commands = []
        for block_id, block in zip(ids, path):
            if block_id in old: continue
            self.state["committed_blocks"].append(block_id)
            command = block["command"]
            if command is not None:
                cid = command["command_id"]
                known = next((c for c in self.state["committed_commands"] if c["command_id"] == cid), None)
                if known is not None and known != command: raise ProtocolRejected("conflicting executed command")
                if known is None:
                    self.state["committed_commands"].append(deepcopy(command)); new_commands.append(cid)
                self.state["pending"].pop(cid, None)
        self.state["decisions"].append(dict(qc=deepcopy(qc), branch=path, executed_command_ids=new_commands))
        self._enter_view(max(self.view, qc["view"]+1))

    def resend(self):
        """Retry only journaled current-view votes/phases plus the latest QC.

        Synchronization forwards already valid COMMIT QC and block data. It
        supplies no additional voting certificate, no ORDER phase and no lock
        reset. Histories are intentionally retained, not claimed bounded.
        """
        out = []
        nv = self.state["new_view_log"].get(str(self.view))
        if nv: out.append((self.leader(), deepcopy(nv)))
        for phase in PHASES:
            vote = self.state["vote_log"].get(str(self.view), {}).get(phase)
            if vote: out.append((self.leader(), deepcopy(vote)))
        if self.node == self.leader():
            messages = self.state["leader_messages"].get(str(self.view), {})
            for kind in ("PREPARE", "PRECOMMIT", "COMMIT", "DECIDE"):
                if kind in messages:
                    out.extend((n, deepcopy(messages[kind])) for n in self.config.members)
        if self.state["decisions"]:
            last = self.state["decisions"][-1]
            envelope = self._envelope("SYNC", last["qc"]["view"], qc=last["qc"], branch=last["branch"])
            out.extend((n, deepcopy(envelope)) for n in self.config.members if n != self.node)
        # Requests remain available after leader failures without client resubmit.
        for command in self.state["pending"].values():
            envelope = self._envelope("REQUEST", self.view, command=command)
            out.append((self.leader(), envelope))
        return out

    def status(self):
        return dict(engine="basic_hotstuff", implementation_revision=KERNEL_REVISION, node=self.node, view=self.view, leader=self.leader(),
            prepare_qc=deepcopy(self.state["prepare_qc"]), locked_qc=deepcopy(self.state["locked_qc"]),
            committed_commands=deepcopy(self.state["committed_commands"]),
            committed_blocks=list(self.state["committed_blocks"]), pending_ids=sorted(self.state["pending"]),
            decisions=len(self.state["decisions"]), failure_streak=self.state["failure_streak"],
            qc_crypto="individual_ed25519_signatures_not_threshold", static_membership=True)

    def history(self):
        return dict(commands=deepcopy(self.state["committed_commands"]),
            blocks=list(self.state["committed_blocks"]), decisions=deepcopy(self.state["decisions"]))

    def close(self): self.store.close()
