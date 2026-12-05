"""Read-only verification of saved stage-two process evidence.

This auditor does not run Replica or issue certificates. Public deterministic
fixture keys can be reconstructed to pin development registries. Its scope is
the authenticity, consistency and replay of saved evidence, not an independent
consensus proof or a claim of production key secrecy.
"""
from __future__ import annotations

from collections import defaultdict
from hashlib import sha256
import json
from pathlib import Path
import sqlite3

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from ..common import (Certificate, Configuration, ProtocolRejected, Vote, canonical,
    digest, fixture_keys, public_registry, signature_message, validate_registry,
    verify_certificate)
from ..continuity import ContinuityLedger, EpochHistory, checkpoint_content
from ..validation import LedgerValidator
from .wire import verify_message


def _require(condition, explanation):
    if not condition:
        raise ProtocolRejected("saved evidence: " + explanation)


def _single_vote(purpose, body, vote, registry):
    try:
        parsed = Vote(**vote)
        Ed25519PublicKey.from_public_bytes(bytes.fromhex(registry[parsed.node])).verify(
            bytes.fromhex(parsed.signature), signature_message(purpose, body))
    except (TypeError, ValueError, KeyError, InvalidSignature) as exc:
        raise ProtocolRejected("saved evidence: invalid individual attestation") from exc
    return parsed


def audit_commit_proof(qc, config, registry, order):
    """Verify an exact-value prepared/commit certificate without Replica code."""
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
        counts = {}
        for kind, messages in (("PREPARE", prepared["prepares"]), ("COMMIT", qc["commits"])):
            _require(isinstance(messages, list), kind + " votes are not a list")
            signers = []
            for message in messages:
                other = verify_message(message, registry)
                _require(message["kind"] == kind and canonical(other) == canonical(expected), kind + " value/view mismatch")
                _require(message["sender"] in config.members, kind + " unauthorized signer")
                signers.append(message["sender"])
            _require(len(signers) == len(set(signers)) and len(signers) >= config.quorum,
                     kind + " lacks distinct quorum")
            counts[kind.lower() + "_signers"] = len(signers)
        return dict(view=body["view"], **counts)
    except (KeyError, TypeError, ValueError, IndexError, AttributeError) as exc:
        if isinstance(exc, ProtocolRejected):
            raise
        raise ProtocolRejected("saved evidence: malformed commit proof") from exc


def _nested_certificates(value):
    if isinstance(value, dict):
        if set(value) == {"purpose", "body", "signatures"}:
            yield Certificate.from_dict(value)
        for child in value.values():
            yield from _nested_certificates(child)
    elif isinstance(value, list):
        for child in value:
            yield from _nested_certificates(child)


def audit_case(case, directory, *, require_attestations=False):
    """Audit one stopped process case from public configs and SQLite journals.

    Configuration file hashes are returned as provenance; callers must pin them
    in their source/result manifest. This API cannot authenticate a directory
    whose public trust roots and all evidence were replaced together.
    """
    try:
        return _audit_case(case, Path(directory), require_attestations)
    except (KeyError, TypeError, ValueError, IndexError, AttributeError, sqlite3.Error) as exc:
        if isinstance(exc, ProtocolRejected):
            raise
        raise ProtocolRejected("saved evidence: malformed case or journal") from exc


def _audit_case(case, directory, require_attestations):
    _require(isinstance(case, dict) and case.get("completed") is True, "case did not complete")
    _require(type(case.get("seed")) is int, "case seed")
    _require(isinstance(case.get("orders"), list) and case["orders"], "missing chronological orders")
    _require(isinstance(case.get("statuses"), dict), "missing process statuses")
    _require(case.get("finalized_orders") == len(case["orders"]), "reported finalized order count")
    files = sorted(directory.glob("*.config.json"))
    _require(bool(files), "no pinned configuration files")
    configs, hashes, nodes = {}, {}, {}
    registry = None
    for path in files:
        raw = path.read_bytes()
        config = json.loads(raw)
        genesis = Configuration.from_dict(config["genesis"])
        _require(genesis.chain not in configs, "duplicate chain configuration")
        admitted = validate_registry(config["registry"])
        if registry is None:
            registry = admitted
        _require(admitted == registry, "configurations disagree on public registry")
        _require(set(genesis.members) <= set(config["addresses"]), "genesis outside chain participants")
        for node in config["addresses"]:
            _require(node not in nodes and node in registry, "ambiguous or unadmitted process")
            nodes[node] = genesis.chain
        configs[genesis.chain] = config
        hashes[path.name] = sha256(raw).hexdigest()
    _require(set(nodes) == set(registry), "registry/process roster mismatch")
    _require(case.get("public_registry") == registry, "receipt public registry mismatch")
    public_fixture = public_registry(fixture_keys(tuple(registry), case["seed"]))
    _require(public_fixture == registry, "public fixture registry does not match declared seed")
    _require(set(case["statuses"]) == set(nodes), "status process roster mismatch")
    _require(case.get("replica_processes") == len(nodes), "reported process count")
    if "chains" in case:
        _require(case["chains"] == len(configs), "reported chain count")
    roots = {chain: config["genesis"] for chain, config in configs.items()}
    initials = {chain: config["initial_state"] for chain, config in configs.items()}
    parents = next(iter(configs.values())).get("parents", {})
    if "topology" in case:
        _require(case["topology"] == parents, "receipt hierarchy topology")
    histories = {}
    for chain, config in configs.items():
        _require(config.get("parents", {}) == parents, "configurations disagree on topology")
        _require(config.get("genesis_by_chain") == roots and config.get("initial_states") == initials,
                 "configurations disagree on dependency trust roots")
        validator = LedgerValidator(chain, histories, parents) if config.get("ledger") else None
        histories[chain] = EpochHistory(Configuration.from_dict(config["genesis"]), registry,
            application_state=config["initial_state"], application_validator=validator)
    expected, authorized, configurations, positions = defaultdict(list), {}, {}, {}
    for chain, history in histories.items():
        positions[(chain, 0)] = dict(configuration=history.active, ready=None,
                                     state=history.machine.application_state)
    for row in case["orders"]:
        _require(isinstance(row, dict) and set(row) == {"chain", "sequence", "certificate"}, "chronological row fields")
        cert = Certificate.from_dict(row["certificate"])
        chain = row["chain"]
        _require(chain in histories and cert.body["chain"] == chain, "chronological chain")
        _require(type(row["sequence"]) is int and row["sequence"] == cert.body["sequence"], "chronological sequence")
        history = histories[chain]
        authorized[(chain, row["sequence"])] = history.active
        configurations[history.active.digest] = history.active
        if cert.body["command"].get("type") == "PREPARE":
            candidate = Configuration.from_dict(cert.body["command"]["candidate"])
            _require(set(candidate.members) <= set(configs[chain]["addresses"]), "transition escapes chain admission")
            configurations[candidate.digest] = candidate
        history.apply_order(cert)
        expected[chain].append(cert)
        positions[(chain, history.sequence)] = dict(configuration=history.active,
            ready=history.machine.ready_content() if history.machine.pending_transition else None,
            state=history.machine.application_state)
    if "histories" in case:
        _require(set(case["histories"]) == set(histories), "reported history chains")
        for chain, history in histories.items():
            _require(case["histories"][chain] == history.to_dict(), "reported replayed history mismatch")
    if "global_original_operations" in case:
        _require("global-0" in histories and case["global_original_operations"] ==
                 len(histories["global-0"].machine.application_state["operations"]), "global original count")
    order_ids = {cert.digest: cert for certificates in expected.values() for cert in certificates}
    voted, attested = defaultdict(dict), defaultdict(dict)
    total_outbound = unique_outbound = proof_count = 0
    attestation_rows = 0
    availability = {}
    journal_hashes = {}
    proof_cache = set()
    for node, chain in sorted(nodes.items()):
        path = directory / node.replace("/", "_") / "replica.sqlite"
        _require(path.is_file(), "missing process voting journal")
        journal_hashes[node] = sha256(path.read_bytes()).hexdigest()
        with sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True) as db:
            db.execute("BEGIN")
            _require(db.execute("PRAGMA quick_check").fetchone() == ("ok",), "SQLite integrity")
            row = db.execute("SELECT value FROM metadata WHERE key='identity'").fetchone()
            _require(row is not None, "journal identity metadata")
            identity = json.loads(row[0])
            config, history = configs[chain], histories[chain]
            _require(identity.get("node") == node and identity.get("registry") == registry
                and identity.get("genesis") == history.genesis.digest
                and identity.get("initial_state") == digest(config["initial_state"])
                and identity.get("validity_policy") == dict(ledger=bool(config.get("ledger")), parents=parents)
                and set(identity.get("participants", [])) == set(config["addresses"]), "journal trust identity mismatch")
            row = db.execute("SELECT value FROM state WHERE id=1").fetchone()
            _require(row is not None, "missing persistent replica state")
            state = json.loads(row[0])
            _require(isinstance(state.get("history"), list) and len(state["history"]) == len(expected[chain]), "journal finalized prefix length")
            for record, reference in zip(state["history"], expected[chain]):
                cert = Certificate.from_dict(record)
                _require(cert.digest == reference.digest, "journal finalized prefix content")
                verify_certificate(cert, authorized[(chain, cert.body["sequence"])], registry, "ORDER")
            status = case["statuses"][node]
            machine = history.machine
            for field, value in dict(node=node, chain=chain, sequence=history.sequence,
                    epoch=history.active.epoch, configuration=history.active.digest,
                    log_head=history.log_head, phase=machine.phase,
                    application_height=machine.application_height,
                    active=node in history.active.members).items():
                _require(type(status.get(field)) is type(value) and status[field] == value,
                         "reported process " + field)
            seen = set()
            for recipient, encoded in db.execute("SELECT recipient,message FROM outbound ORDER BY id"):
                total_outbound += 1
                _require(recipient in config["addresses"] and recipient != node, "journal outbound recipient")
                key = sha256(encoded.encode()).hexdigest()
                if key in seen:
                    continue
                seen.add(key)
                message = json.loads(encoded)
                body = verify_message(message, registry)
                _require(message["sender"] == node, "outbox signed by another process")
                unique_outbound += 1
                if message["kind"] != "ORDER_VOTE":
                    continue
                _require(set(body) == {"order", "vote", "commit_qc"}, "stable vote envelope fields")
                value = body["order"]
                content_id = digest(dict(purpose="ORDER", body=value))
                _require(content_id in order_ids, "journal stable vote absent from declared finalized case")
                vote = _single_vote("ORDER", value, body["vote"], registry)
                config_at_order = authorized[(value["chain"], value["sequence"])]
                _require(vote.node == node and node in config_at_order.members, "stable vote process authority")
                proof_id = digest(body["commit_qc"])
                if proof_id not in proof_cache:
                    audit_commit_proof(body["commit_qc"], config_at_order, registry, value)
                    proof_cache.add(proof_id)
                    proof_count += 1
                voted[content_id][node] = vote.signature
            tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            availability[node] = "stage2_attestations" in tables
            if availability[node]:
                for purpose, encoded_body, encoded_vote, sequence in db.execute(
                        "SELECT purpose,body,vote,own_sequence FROM stage2_attestations ORDER BY id"):
                    _require(purpose in {"READY", "CHECKPOINT"}, "unexpected attestation purpose")
                    body, vote = json.loads(encoded_body), json.loads(encoded_vote)
                    parsed = _single_vote(purpose, body, vote, registry)
                    _require(parsed.node == node and type(sequence) is int and 0 <= sequence <= history.sequence,
                             "attestation process/position")
                    _require(body["chain"] == chain, "attestation chain")
                    position = positions[(chain, sequence)]
                    if purpose == "READY":
                        _require(position["ready"] is not None and body == position["ready"],
                                 "READY was not journaled against its prepared snapshot")
                        _require(node in configurations[body["configuration"]].members,
                                 "READY signer outside incoming committee")
                    else:
                        _require(node in position["configuration"].members
                            and body["epoch"] == position["configuration"].epoch,
                            "checkpoint signer/epoch at attestation position")
                        source = history.apply_record(body["source_order"])
                        _require(source["certificate"]["body"]["sequence"] <= sequence,
                                 "checkpoint attested before source finality")
                        wanted = checkpoint_content(history, body["source_order"],
                            body["destination_chain"], body["previous_checkpoint"])
                        _require(body == wanted and parents.get(chain) == body["destination_chain"],
                                 "checkpoint attestation does not bind pinned source/parent")
                        if configs[chain].get("ledger"):
                            head = ContinuityLedger(chain, position["state"]).export_head(body["destination_chain"])
                            _require(head == body["previous_checkpoint"], "checkpoint attestation export predecessor")
                    attested[(purpose, digest(body))][node] = parsed.signature
                    attestation_rows += 1
    for content_id, cert in order_ids.items():
        config = authorized[(cert.body["chain"], cert.body["sequence"])]
        _require(len(voted[content_id]) >= config.quorum, "ORDER lacks separately journaled stable-vote quorum")
        for vote in cert.signatures:
            _require(voted[content_id].get(vote.node) == vote.signature,
                     "certificate signer missing matching own-process stable vote")
    have_attestations = all(availability.values())
    _require(not require_attestations or have_attestations, "required attestation journals unavailable")
    matched_attestations = set()
    if have_attestations:
        for cert in _nested_certificates(case["orders"]):
            if cert.purpose not in {"READY", "CHECKPOINT"}:
                continue
            _require(cert.body["configuration"] in configurations, "attestation configuration ancestry")
            verify_certificate(cert, configurations[cert.body["configuration"]], registry, cert.purpose)
            recorded = attested[(cert.purpose, digest(cert.body))]
            for vote in cert.signatures:
                _require(recorded.get(vote.node) == vote.signature, "missing independent durable READY/checkpoint attestation")
                matched_attestations.add((cert.purpose, digest(cert.body), vote.node))
    return dict(completed=True, scope="saved_process_evidence_verification_not_consensus_proof",
        chains=len(histories), replica_journals=len(nodes), finalized_orders=len(order_ids),
        replayed_order_instances=sum(len(expected[chain]) for chain in nodes.values()),
        outbound_rows=total_outbound, unique_own_signed_outbound=unique_outbound,
        independently_checked_commit_proofs=proof_count,
        stable_vote_process_attestations=sum(len(v) for v in voted.values()),
        attestation_journal_available=have_attestations, attestation_rows=attestation_rows,
        matched_ready_checkpoint_process_attestations=len(matched_attestations),
        configuration_sha256=hashes, journal_sha256=journal_hashes,
        seed=case["seed"], registry_pinned_to_public_fixture_seed=True,
        final_chain_heads={chain: history.log_head for chain, history in histories.items()})
