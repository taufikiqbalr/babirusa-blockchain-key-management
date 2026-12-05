"""Public-key-only verification of stopped Basic HotStuff replica evidence."""
from __future__ import annotations

from copy import deepcopy
import json
from pathlib import Path
import sqlite3

from ..common import Configuration, ProtocolRejected, canonical, digest, validate_registry
from .hotstuff import BasicHotStuff, PHASES, verify_message


class PublicHotStuffVerifier(BasicHotStuff):
    """Read-only proof checks sharing the kernel's exact certificate predicates.

    No private key, voting journal, TCP transport or signing operation exists on
    this verifier. It cannot issue protocol output or execute a voting transition.
    """
    def __init__(self, configuration, registry):
        self.config = configuration if isinstance(configuration, Configuration) else Configuration.from_dict(configuration)
        self.registry = validate_registry(registry)
        self.genesis_block = dict(parent=None, command=None, view=0, proposer=None)
        self.genesis = digest(dict(configuration=self.config.digest, block=self.genesis_block))
        self.genesis_qc = dict(phase="GENESIS", view=0, node=self.genesis, votes=[])
        self.state = dict(nodes={self.genesis:self.genesis_block})

    def _envelope(self, *args, **kwargs): raise ProtocolRejected("public verifier cannot sign")
    def receive(self, *args, **kwargs): raise ProtocolRejected("public verifier cannot vote")
    submit = receive
    timeout = receive

    def verify_decisions(self, decisions):
        if not isinstance(decisions, list): raise ProtocolRejected("decisions must be a list")
        committed, commands = [self.genesis], []
        for decision in decisions:
            if not isinstance(decision, dict) or set(decision) != {"qc", "branch", "executed_command_ids"}:
                raise ProtocolRejected("invalid HotStuff decision record")
            qc = self.verify_qc(decision["qc"], phase="COMMIT")
            self._import_certified_branch(decision["branch"], qc)
            if not self.extends(qc["node"], committed[-1]) or qc["node"] == committed[-1]:
                raise ProtocolRejected("non-growing or conflicting HotStuff decided branch")
            new_ids = []
            for block in decision["branch"]:
                block_id = self._block_id(block)
                if block_id in committed: continue
                committed.append(block_id)
                if block["command"] is not None:
                    commands.append(deepcopy(block["command"]))
                    new_ids.append(block["command"]["command_id"])
            if decision["executed_command_ids"] != new_ids:
                raise ProtocolRejected("decided commands differ from certified branch")
        return dict(commands=commands, blocks=committed, decisions=len(decisions))


def audit_directory(directory):
    """Verify every stopped local journal and mutually comparable prefixes.

    No completion or performance claim is inferred. A lagging prefix is retained;
    conflicting prefixes, fabricated quorums, changed own signatures and unsafe
    journal phase order are rejected. This is evidence validation, not a proof.
    """
    directory = Path(directory)
    config = json.loads((directory/"configuration.json").read_text())
    configuration = Configuration.from_dict(config["configuration"])
    registry = validate_registry(config["registry"])
    result, prefixes, own_votes, all_qcs, required_quorums = [], [], {}, {}, set()
    for node in configuration.members:
        path = directory/node.replace("/", "_")/"replica.sqlite"
        connection = sqlite3.connect("file:"+str(path.resolve())+"?mode=ro", uri=True)
        try:
            metadata = json.loads(connection.execute("SELECT value FROM metadata WHERE key='identity'").fetchone()[0])
            if metadata != dict(engine="basic_hotstuff/v1", node=node,
                    configuration=configuration.to_dict(), registry=registry):
                raise ProtocolRejected("HotStuff journal trust root/identity mismatch")
            state = json.loads(connection.execute("SELECT value FROM state WHERE id=1").fetchone()[0])
            verifier = PublicHotStuffVerifier(configuration, registry)
            verified = verifier.verify_decisions(state["decisions"])
            if verified["commands"] != state["committed_commands"] or verified["blocks"] != state["committed_blocks"]:
                raise ProtocolRejected("journal committed prefix is not its public QC branch")
            for phase, qc in (("PREPARE", state["prepare_qc"]), ("PRECOMMIT", state["locked_qc"])):
                verifier.verify_qc(qc, phase="PREPARE" if qc == verifier.genesis_qc else phase)
                verifier._import_certified_branch(verifier._branch(qc["node"]) if qc["node"] in verifier.state["nodes"]
                    else _state_branch(verifier, state, qc["node"]), qc)
            def remember_qc(qc):
                verifier.verify_qc(qc)
                all_qcs[digest(qc)] = deepcopy(qc)
            remember_qc(state["prepare_qc"]); remember_qc(state["locked_qc"])
            for decision in state["decisions"]: remember_qc(decision["qc"])
            for messages in state["leader_messages"].values():
                for kind, envelope in messages.items():
                    body = verify_message(envelope, registry)
                    if envelope["sender"] != node: raise ProtocolRejected("leader phase signed by another identity")
                    if kind == "PREPARE": remember_qc(body["justify"])
                    else:
                        remember_qc(body["qc"])
                        if kind == "PRECOMMIT" and state["prepare_qc"]["view"] < body["qc"]["view"]:
                            raise ProtocolRejected("leader forgot a higher PREPARE QC that it already formed")
            for envelope in state["new_view_log"].values(): remember_qc(envelope["body"]["high_qc"])
            for group in state["new_views"].values():
                for envelope in group.values(): remember_qc(envelope["body"]["high_qc"])
            votes_count = 0
            historical_lock_node, historical_lock_view = verifier.genesis, 0
            for view, phases in sorted(state["vote_log"].items(), key=lambda pair:int(pair[0])):
                if not set(phases) <= set(PHASES): raise ProtocolRejected("unknown durable voting phase")
                prior_node = None
                for phase in PHASES:
                    if phase not in phases:
                        if any(p in phases for p in PHASES[PHASES.index(phase)+1:]):
                            raise ProtocolRejected("durable vote skipped a HotStuff phase")
                        continue
                    envelope = phases[phase]
                    body = verify_message(envelope, registry)
                    verifier._check_body(body, {"node"})
                    if (envelope["sender"] != node or envelope["kind"] != phase+"_VOTE"
                            or body["view"] != int(view) or (prior_node is not None and body["node"] != prior_node)):
                        raise ProtocolRejected("durable own vote changed node/view/sender")
                    prior_node = body["node"]
                    if state["accepted"].get(view) != prior_node:
                        raise ProtocolRejected("vote lacks matching accepted PREPARE")
                    own_votes[(phase, int(view), prior_node, node)] = envelope["signature"]
                    if phase in {"PRECOMMIT", "COMMIT"}:
                        required_quorums.add(("PREPARE" if phase == "PRECOMMIT" else "PRECOMMIT", int(view), prior_node))
                    votes_count += 1
                if "PREPARE" in phases:
                    voted_node = phases["PREPARE"]["body"]["node"]
                    branch = _state_branch(verifier, state, voted_node)
                    verifier._import_branch(branch, voted_node)
                    block = verifier.state["nodes"][voted_node]
                    parent_view = 0 if block["parent"] == verifier.genesis else verifier.state["nodes"][block["parent"]]["view"]
                    if block["parent"] != verifier.genesis:
                        required_quorums.add(("PREPARE", parent_view, block["parent"]))
                    if block["view"] != int(view) or not (verifier.extends(voted_node, historical_lock_node)
                            or parent_view > historical_lock_view):
                        raise ProtocolRejected("historic PREPARE vote violates safeNode against prior own lock")
                if "COMMIT" in phases:
                    historical_lock_node = phases["COMMIT"]["body"]["node"]
                    historical_lock_view = int(view)
            if (state["locked_qc"]["node"], state["locked_qc"]["view"]) != (historical_lock_node, historical_lock_view):
                raise ProtocolRejected("durable lockedQC differs from actual own COMMIT vote history")
            outgoing = 0
            for recipient, raw in connection.execute("SELECT recipient,message FROM outbound ORDER BY id"):
                envelope = json.loads(raw)
                verify_message(envelope, registry)
                if recipient not in configuration.members or envelope["sender"] != node:
                    raise ProtocolRejected("outbound journal contains another replica's issued envelope")
                if envelope["kind"] in {phase+"_VOTE" for phase in PHASES}:
                    body = envelope["body"]; phase = envelope["kind"][:-5]
                    if state["vote_log"].get(str(body["view"]), {}).get(phase) != envelope:
                        raise ProtocolRejected("issued own phase vote missing or changed in durable vote_log")
                outgoing += 1
            prefixes.append(verified["commands"])
            result.append(dict(node=node, committed_commands=len(verified["commands"]), decisions=verified["decisions"],
                own_phase_votes=votes_count, durable_outbound=outgoing, view=state["view"]))
        finally: connection.close()
    for phase, view, node in required_quorums:
        actual = {signer for voted_phase, voted_view, voted_node, signer in own_votes
            if (voted_phase, voted_view, voted_node) == (phase, view, node)}
        if len(actual) < configuration.quorum:
            raise ProtocolRejected("historic vote has no actual own-journal quorum for its phase/parent justification")
    linked_qc_votes = 0
    for qc in all_qcs.values():
        if qc["phase"] == "GENESIS": continue
        for envelope in qc["votes"]:
            identity = (qc["phase"], qc["view"], qc["node"], envelope["sender"])
            if own_votes.get(identity) != envelope["signature"]:
                raise ProtocolRejected("QC vote is absent from the signer's actual durable own-vote journal")
            linked_qc_votes += 1
    for first in prefixes:
        for second in prefixes:
            n = min(len(first), len(second))
            if first[:n] != second[:n]: raise ProtocolRejected("conflicting Basic HotStuff command prefixes")
    return dict(passed=True, replicas=result, same_complete_prefix=all(p == prefixes[0] for p in prefixes),
        distinct_committed_commands=max(map(len, prefixes), default=0),
        qc_signatures_linked_to_own_journals=linked_qc_votes, historic_safe_node_checked=True,
        static_membership=True, public_key_only=True, threshold_signatures=False,
        interpretation="signed-evidence checks; finite cases do not prove Byzantine safety/liveness")


def _state_branch(verifier, state, tip):
    # Own a public, finite copy. This never reads any private key file.
    saved = verifier.state["nodes"]
    try:
        verifier.state["nodes"] = deepcopy(state["nodes"])
        return verifier._branch(tip)
    finally: verifier.state["nodes"] = saved
