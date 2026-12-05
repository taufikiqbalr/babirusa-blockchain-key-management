"""Versioned, bounded composition of ordinary ledger primitives in one APPLY.

The signed state carries only the current batch witness, never its predecessor
or complete parent ORDERs. This is application external validity, not a new
quorum rule: source exports and parent inclusions remain certified historical
APPLYs, and receipt debt is removed only by this newly finalized source APPLY.
All participants and auditors must understand this version before its use.
"""
from __future__ import annotations

import json
import re

from ..common import Certificate, ProtocolRejected, canonical, digest, verify_certificate
from ..continuity import ContinuityLedger
from ..stage6g.receipts import (candidate_compact_parent_receipt,
    candidate_from_receipt_reference, is_receipt_reference)


BATCH_FIELD = "batch_witness"
BATCH_SCHEMA = "abobft-ledger-batch/v1"
MAX_BATCH_STEPS = 8
MAX_BATCH_OPERATIONS = 32
MAX_BATCH_WITNESS_BYTES = 16384
_MAPS = frozenset({"operations", "key_records", "anchors", "source_heads", "source_heights",
    "pending_exports", "receipts", "export_heads", "export_heights"})
_KINDS = frozenset({"key_update", "queue_export", "accept_checkpoint", "parent_receipt"})


def _fail(message):
    raise ProtocolRejected("ledger batch: " + message)


def _identity(value, *, checkpoint=False):
    if (type(value) is not str or not value or len(value) > 256
            or checkpoint and re.fullmatch(r"[0-9a-f]{64}", value) is None):
        _fail("invalid referenced identity")
    return value


def _fields(value, expected, label):
    if type(value) is not dict or set(value) != expected:
        _fail("invalid " + label + " fields")


def _state_shape(state, chain):
    if (type(state) is not dict or state.get("chain") != chain
            or set(state) not in ({"chain"} | _MAPS, {"chain", BATCH_FIELD} | _MAPS)
            or any(type(state.get(name)) is not dict for name in _MAPS)):
        _fail("unsupported ledger state schema")


def _history(histories, chain):
    if chain not in histories or histories[chain].chain != chain:
        _fail("referenced history is unavailable")
    return histories[chain]


def _checkpoint_from(state, name, identity):
    _identity(identity, checkpoint=True)
    try:
        value = state[name][identity]
        if name == "pending_exports":
            value = value["checkpoint"]
        certificate = Certificate.from_dict(value)
    except (KeyError, TypeError, ValueError) as exc:
        raise ProtocolRejected("ledger batch: referenced checkpoint is absent or malformed") from exc
    if certificate.digest != identity or certificate.purpose != "CHECKPOINT":
        _fail("checkpoint identity or purpose differs")
    return certificate


def _verify_export_reference(certificate, reference, source):
    """Freshly authenticate a pinned source APPLY that already contains debt."""
    _fields(reference, {"sequence", "order"}, "source-export reference")
    sequence = reference["sequence"]
    if type(sequence) is not int or sequence < 1:
        _fail("invalid source-export sequence")
    _identity(reference["order"], checkpoint=True)
    exported = Certificate.from_dict(source.order_record(sequence))
    body = exported.body
    if (exported.purpose != "ORDER" or exported.digest != reference["order"]
            or body.get("chain") != source.chain or body.get("sequence") != sequence
            or body.get("command", {}).get("type") != "APPLY"):
        _fail("source-export reference does not bind an exact APPLY")
    verify_certificate(exported, source.configuration_for(body["epoch"]), source.registry, purpose="ORDER")
    record = source.apply_record(exported.digest)
    if canonical(record["certificate"]) != canonical(exported.to_dict()):
        _fail("source-export APPLY record disagrees with its historical ORDER")
    if record["application_height"] <= certificate.body["application_height"]:
        _fail("source export must follow the checkpoint's source APPLY")
    obligation = record["state"].get("pending_exports", {}).get(certificate.digest)
    if (type(obligation) is not dict
            or canonical(obligation.get("checkpoint")) != canonical(certificate.to_dict())
            or obligation.get("destination_chain") != certificate.body["destination_chain"]
            or canonical(obligation.get("operation_ids")) != canonical(certificate.body["operation_ids"])):
        _fail("checkpoint has no exact previously finalized source export")


def source_export_reference(certificate, source):
    """Find existing authoritative proof data, without an index or result cache."""
    for row in source.iter_apply_orders(newest=False,
            state_maps=("pending_exports",), state_key=certificate.digest):
        reference = {"sequence": row["body"]["sequence"], "order": Certificate.from_dict(row).digest}
        try:
            _verify_export_reference(certificate, reference, source)
        except (ProtocolRejected, KeyError, TypeError, ValueError):
            continue
        return reference
    _fail("source has not finalized an exact queued export")


def _check_witness(witness, before):
    _fields(witness, {"schema", "previous_state", "steps"}, "witness")
    if witness["schema"] != BATCH_SCHEMA or witness["previous_state"] != digest(before):
        _fail("witness version or previous-state digest differs")
    steps = witness["steps"]
    if type(steps) is not list or not 2 <= len(steps) <= MAX_BATCH_STEPS:
        _fail("batch must contain two to eight primitives")
    if len(canonical(witness)) > MAX_BATCH_WITNESS_BYTES:
        _fail("witness exceeds its byte bound")
    direct = []
    for step in steps:
        if (type(step) is not dict or type(step.get("kind")) is not str
                or step["kind"] not in _KINDS):
            _fail("unsupported primitive")
        if step["kind"] == "key_update":
            _fields(step, {"kind", "operation_ids"}, "key-update witness")
            identities = step["operation_ids"]
            if type(identities) is not list or not 1 <= len(identities) <= MAX_BATCH_OPERATIONS:
                _fail("invalid key-operation reference count")
            direct.extend(_identity(value) for value in identities)
    if len(direct) > MAX_BATCH_OPERATIONS or len(set(direct)) != len(direct):
        _fail("key-operation references exceed the bound or repeat")


def _apply_reference(ledger, step, proposed, histories, parents, pending_before):
    chain, kind = ledger.chain, step["kind"]
    if kind == "key_update":
        try:
            operations = [proposed["operations"][identity] for identity in step["operation_ids"]]
        except (KeyError, TypeError) as exc:
            raise ProtocolRejected("ledger batch: operation reference is absent") from exc
        return ledger.candidate_operations(operations)
    if kind == "queue_export":
        _fields(step, {"kind", "checkpoint"}, "export witness")
        certificate = _checkpoint_from(proposed, "pending_exports", step["checkpoint"])
        if certificate.body.get("destination_chain") != parents.get(chain):
            _fail("export is not addressed to the authorized parent")
        return ledger.candidate_queue_export(certificate, _history(histories, chain))
    if kind == "accept_checkpoint":
        _fields(step, {"kind", "checkpoint", "source_export"}, "acceptance witness")
        certificate = _checkpoint_from(proposed, "anchors", step["checkpoint"])
        source = certificate.body.get("chain")
        if parents.get(source) != chain:
            _fail("checkpoint does not follow an authorized hierarchy edge")
        history = _history(histories, source)
        # A CHECKPOINT QC alone is not a durable export. Keep the actual
        # source-APPLY barrier even when several parent primitives are composed.
        _verify_export_reference(certificate, step["source_export"], history)
        return ledger.candidate_accept_checkpoint(certificate, history)
    _fields(step, {"kind", "checkpoint"}, "receipt witness")
    identity = _identity(step["checkpoint"], checkpoint=True)
    if identity not in pending_before:
        _fail("receipt may discharge only debt pending before this batch")
    try:
        reference = proposed["receipts"][identity]
    except KeyError as exc:
        raise ProtocolRejected("ledger batch: receipt reference is absent") from exc
    if not is_receipt_reference(reference) or parents.get(chain) != reference.get("parent_chain"):
        _fail("receipt lacks an authorized compact parent reference")
    return candidate_from_receipt_reference(ledger, reference,
        _history(histories, reference["parent_chain"]), identity)


def validate_batch_transition(previous, proposed, chain, histories, parents):
    """Reconstruct every bounded step and compare the complete signed state."""
    try:
        before = ContinuityLedger(chain, previous).snapshot()
        _state_shape(before, chain)
        _state_shape(proposed, chain)
        witness = proposed[BATCH_FIELD]
        _check_witness(witness, before)
        working = before
        for step in witness["steps"]:
            candidate = _apply_reference(ContinuityLedger(chain, working), step, proposed,
                histories, parents, before["pending_exports"])
            if canonical(candidate) == canonical(working):
                _fail("every primitive must have an effect")
            if len(set(candidate["operations"]) - set(before["operations"])) > MAX_BATCH_OPERATIONS:
                _fail("new original operations exceed the batch bound")
            working = candidate
        working[BATCH_FIELD] = witness
        if canonical(working) != canonical(proposed):
            _fail("final state differs from primitive reconstruction")
        return True
    except (KeyError, TypeError, ValueError, IndexError, AttributeError) as exc:
        if isinstance(exc, ProtocolRejected):
            raise
        raise ProtocolRejected("ledger batch: malformed transition") from exc


def _candidate_batch(ledger, intents, histories, parents):
    """Build a proposed batch from already admitted ordinary logical intents.

    A failed, obsolete or idempotent primitive rejects this candidate entirely.
    The scheduler may then retain the ordinary single-primitive path. No intent
    is acknowledged here and no queued/debt/history object is changed.
    """
    if type(intents) is not list or not 2 <= len(intents) <= MAX_BATCH_STEPS:
        _fail("batch must contain two to eight primitives")
    before = ledger.snapshot()
    _state_shape(before, ledger.chain)
    working, steps = before, []
    direct_count = 0
    for intent in intents:
        if (type(intent) is not dict or type(intent.get("kind")) is not str
                or intent["kind"] not in _KINDS):
            _fail("unsupported logical primitive")
        kind = intent["kind"]
        current = ContinuityLedger(ledger.chain, working)
        if kind == "key_update":
            _fields(intent, {"kind", "operations"}, "key-update intent")
            operations = intent["operations"]
            if type(operations) is not list or not 1 <= len(operations) <= MAX_BATCH_OPERATIONS:
                _fail("invalid key-operation count")
            direct_count += len(operations)
            if direct_count > MAX_BATCH_OPERATIONS:
                _fail("key-operation references exceed the batch bound")
            candidate = current.candidate_operations(operations)
            step = {"kind": kind, "operation_ids": [op["operation_id"] for op in operations]}
        elif kind in {"queue_export", "accept_checkpoint"}:
            _fields(intent, {"kind", "checkpoint"}, "checkpoint intent")
            certificate = Certificate.from_dict(intent["checkpoint"])
            step = {"kind": kind, "checkpoint": certificate.digest}
            if kind == "queue_export":
                if certificate.body.get("destination_chain") != parents.get(ledger.chain):
                    _fail("export is not addressed to the authorized parent")
                candidate = current.candidate_queue_export(certificate, _history(histories, ledger.chain))
            else:
                source = certificate.body.get("chain")
                if parents.get(source) != ledger.chain:
                    _fail("checkpoint does not follow an authorized hierarchy edge")
                history = _history(histories, source)
                step["source_export"] = source_export_reference(certificate, history)
                candidate = current.candidate_accept_checkpoint(certificate, history)
        else:
            _fields(intent, {"kind", "checkpoint_digest", "parent_order"}, "receipt intent")
            identity = _identity(intent["checkpoint_digest"], checkpoint=True)
            if identity not in before["pending_exports"]:
                _fail("receipt may discharge only debt pending before this batch")
            parent_order = Certificate.from_dict(intent["parent_order"])
            parent = parent_order.body.get("chain")
            if parents.get(ledger.chain) != parent:
                _fail("receipt did not come from the authorized parent")
            candidate = candidate_compact_parent_receipt(current, parent_order,
                _history(histories, parent), identity)
            step = {"kind": kind, "checkpoint": identity}
        if canonical(candidate) == canonical(working):
            _fail("every primitive must have an effect")
        if len(set(candidate["operations"]) - set(before["operations"])) > MAX_BATCH_OPERATIONS:
            _fail("new original operations exceed the batch bound")
        working, steps = candidate, [*steps, step]
    working[BATCH_FIELD] = {"schema": BATCH_SCHEMA, "previous_state": digest(before), "steps": steps}
    # Do not trust the compiler: the same independent ID-based reconstruction
    # used by voters validates the candidate before it is returned.
    validate_batch_transition(before, working, ledger.chain, histories, parents)
    return json.loads(canonical(working))


def candidate_batch(ledger, intents, histories, parents):
    """Pure all-or-nothing proposal; malformed or ineffective prefixes reject."""
    try:
        return _candidate_batch(ledger, intents, histories, parents)
    except (KeyError, TypeError, ValueError, IndexError, AttributeError) as exc:
        if isinstance(exc, ProtocolRejected):
            raise
        raise ProtocolRejected("ledger batch: malformed logical primitive") from exc
