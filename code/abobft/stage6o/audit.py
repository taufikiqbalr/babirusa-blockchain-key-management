"""Independent phase-QC checks on ordinary temporary prefix-audit copies.

The saved full PREPREPARE, every phase signature and quorum, stable ORDERs,
application replay and cross-chain obligations retain their original checks.
This module never calls a voting-replica verifier or issues/reconstructs votes.
"""
from __future__ import annotations

import json
from pathlib import Path
import sqlite3
from types import FunctionType

from abobft.common import ProtocolRejected, canonical, digest
from abobft.stage2.evidence import audit_commit_proof as audit_full_commit_proof
from abobft.stage2.wire import verify_message
from abobft.stage5 import audit as base
from abobft.stage5c import audit as copied

# Deliberately independent literals: the auditor does not import the engine.
FULL_SCHEMA = "abobft-full-phase/v1"
DIGEST_SCHEMA = "abobft-digest-phase/v1"
AUDIT_SCHEMA = "stage6o/phase-vote-prefix-audit/v1"


def _require(condition, explanation):
    if not condition:
        raise ProtocolRejected("digest saved evidence: " + explanation)


def audit_digest_commit_proof(qc, config, registry, order):
    """Verify a saved digest-phase prepared/commit proof without Replica code.

    This is the original independent exact-order checker with only the expected
    PREPARE/COMMIT body changed. The enclosing prefix auditor freshly replays
    complete ORDERs through the ordinary deterministic application validator.
    """
    try:
        _require(isinstance(qc, dict) and set(qc) == {"prepared", "commits"}, "commit proof fields")
        prepared = qc["prepared"]
        _require(isinstance(prepared, dict) and set(prepared) == {"proposal", "prepares"}, "prepared proof fields")
        proposal = prepared["proposal"]
        body = verify_message(proposal, registry)
        _require(proposal["kind"] == "PREPREPARE", "prepared proposal kind")
        expected = dict(chain=config.chain, epoch=config.epoch, configuration=config.digest,
                        sequence=order["sequence"], view=body.get("view"), value=order)
        _require(type(body.get("view")) is int and body["view"] >= 0, "prepared view")
        _require(type(order["sequence"]) is int and order["sequence"] >= 1, "ORDER position")
        _require(canonical(body) == canonical(expected), "prepared proposal does not bind exact ORDER")
        _require(order["chain"] == config.chain and type(order["epoch"]) is int
                 and order["epoch"] == config.epoch and order["configuration"] == config.digest,
                 "ORDER authorization context")
        leader = config.members[(config.members.index(config.leader) + body["view"]) % len(config.members)]
        _require(proposal["sender"] == leader, "prepared proposal leader")
        phase = {key: value for key, value in expected.items() if key != "value"}
        phase.update(schema=DIGEST_SCHEMA, value_digest=digest(order))
        counts = {}
        for kind, messages in (("PREPARE", prepared["prepares"]), ("COMMIT", qc["commits"])):
            _require(isinstance(messages, list), kind + " votes are not a list")
            signers = []
            for message in messages:
                other = verify_message(message, registry)
                _require(message["kind"] == kind and canonical(other) == canonical(phase),
                         kind + " value digest/view mismatch")
                _require(message["sender"] in config.members, kind + " unauthorized signer")
                signers.append(message["sender"])
            _require(len(signers) == len(set(signers)) and len(signers) >= config.quorum,
                     kind + " lacks distinct quorum")
            counts[kind.lower() + "_signers"] = len(signers)
        return dict(view=body["view"], **counts)
    except (KeyError, TypeError, ValueError, IndexError, AttributeError) as exc:
        if isinstance(exc, ProtocolRejected):
            raise
        raise ProtocolRejected("digest saved evidence: malformed commit proof") from exc


def _copied_mode_pins(directory):
    """Check only materialized copies supplied by the ordinary prefix copier."""
    modes, pins, stable_bindings = [], {}, 0
    paths = sorted(directory.glob("*.config.json"))
    _require(bool(paths), "no pinned configuration files")
    for path in paths:
        config = json.loads(path.read_text())
        settings = config.get("stage6o", {})
        _require(type(settings) is dict and set(settings) <= {"digest_votes"}
                 and type(settings.get("digest_votes", False)) is bool, "invalid assigned digest-vote flag")
        mode = settings.get("digest_votes", False)
        modes.append(mode)
        schema = DIGEST_SCHEMA if mode else FULL_SCHEMA
        addresses = config["addresses"]
        _require(type(addresses) is dict and bool(addresses), "missing assigned process roster")
        for node in addresses:
            _require(type(node) is str and node and node not in pins, "ambiguous assigned process")
            database = directory / node.replace("/", "_") / "replica.sqlite"
            _require(database.is_file(), "missing copied voting journal")
            with sqlite3.connect(database.resolve().as_uri() + "?mode=ro", uri=True) as connection:
                connection.execute("BEGIN")
                row = connection.execute("SELECT value FROM metadata WHERE key='identity'").fetchone()
                _require(row is not None, "journal identity metadata")
                identity = json.loads(row[0])
                _require(type(identity) is dict and identity.get("node") == node
                         and identity.get("phase_vote_schema") == schema, "journal phase-vote mode pin mismatch")
                pins[node] = schema
                # The original auditor deduplicates identical QCs. Bind each
                # stable envelope's ORDER even when its QC was already checked.
                for encoded, in connection.execute("SELECT message FROM outbound ORDER BY id"):
                    message = json.loads(encoded)
                    if message.get("kind") != "ORDER_VOTE":
                        continue
                    body = message["body"]
                    _require(canonical(body["order"]) == canonical(
                        body["commit_qc"]["prepared"]["proposal"]["body"]["value"]),
                        "saved stable vote does not bind its full prepared ORDER")
                    stable_bindings += 1
    _require(all(mode is modes[0] for mode in modes), "mixed assigned phase-vote modes unsupported")
    return modes[0], pins, stable_bindings


def _audit_materialized_case(case, directory):
    """Private callback: directory is the copier's temporary materialization."""
    try:
        directory = Path(directory)
        mode, pins, bindings = _copied_mode_pins(directory)
        verifier = audit_digest_commit_proof if mode else audit_full_commit_proof
        auditor = FunctionType(base._audit_case.__code__, dict(
            base._audit_case.__globals__, audit_commit_proof=verifier),
            base._audit_case.__name__, base._audit_case.__defaults__, base._audit_case.__closure__)
        result = auditor(case, directory)
        checked = result["independently_checked_commit_proofs"]
        result.update(phase_vote_audit_schema=AUDIT_SCHEMA, assigned_digest_votes=mode,
            phase_vote_schema=DIGEST_SCHEMA if mode else FULL_SCHEMA,
            phase_mode_pins_verified=len(pins), phase_mode_pins_by_node=pins,
            independently_checked_digest_commit_proofs=checked if mode else 0,
            independently_checked_full_value_commit_proofs=0 if mode else checked,
            stable_vote_full_value_bindings=bindings)
        return result
    except (KeyError, TypeError, ValueError, AttributeError, IndexError, sqlite3.Error) as exc:
        if isinstance(exc, ProtocolRejected):
            raise
        raise ProtocolRejected("digest saved evidence: malformed materialized case or journal") from exc


def audit_prefix(case, directory):
    """Copy/materialize first; perform all SQLite reads on those copies only."""
    auditor = FunctionType(copied.audit_prefix.__code__, dict(
        copied.audit_prefix.__globals__, audit_case=_audit_materialized_case),
        copied.audit_prefix.__name__, copied.audit_prefix.__defaults__, copied.audit_prefix.__closure__)
    return auditor(case, directory)
