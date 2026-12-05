"""Compact references to parent APPLYs retained in authenticated history.

The reference is an application-state encoding, not a replacement for a quorum
certificate. Both builders freshly verify an actual historical ORDER and rerun
the ordinary exact-anchor/original-payload checks. Complete dependency history
remains authoritative and retained. No verification result is memoized.
"""
from __future__ import annotations

import re

from abobft.common import Certificate, ProtocolRejected, canonical, verify_certificate
from abobft.continuity import ContinuityLedger, EpochHistory


RECEIPT_SCHEMA = "abobft-parent-receipt/v2"
RECEIPT_REFERENCE_SCHEMA = RECEIPT_SCHEMA
REFERENCE_FIELDS = frozenset({
    "schema", "parent_chain", "parent_order", "parent_sequence", "parent_epoch",
    "parent_configuration", "application_height", "checkpoint",
})


def is_receipt_reference(receipt) -> bool:
    """Identify the explicit v2 marker; validation is deliberately separate."""
    return isinstance(receipt, dict) and receipt.get("schema") == RECEIPT_REFERENCE_SCHEMA


def _hash(value) -> bool:
    return isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value) is not None


def _checked_record(parent_order, parent_history):
    """Authenticate the supplied signer set even for already-known content."""
    if (not isinstance(parent_order, Certificate) or parent_order.purpose != "ORDER"
            or not isinstance(parent_history, EpochHistory)):
        raise ProtocolRejected("receipt reference requires a verified parent ORDER history")
    body = parent_order.body
    config = parent_history.configuration_for(body.get("epoch"))
    verify_certificate(parent_order, config, parent_history.registry, purpose="ORDER")
    command = body.get("command")
    if (not isinstance(command, dict) or command.get("type") != "APPLY"
            or type(body.get("sequence")) is not int or body["sequence"] < 1):
        raise ProtocolRejected("receipt reference must identify a parent APPLY")
    position = Certificate.from_dict(parent_history.order_record(body["sequence"]))
    if position.digest != parent_order.digest:
        raise ProtocolRejected("receipt reference differs from the verified parent position")
    record = parent_history.apply_record(parent_order.digest)
    if (type(record.get("application_height")) is not int
            or record["application_height"] < 1
            or canonical(record.get("configuration")) != canonical(config.to_dict())
            or type(record.get("epoch")) is not int or record["epoch"] != config.epoch):
        raise ProtocolRejected("receipt reference has inconsistent verified parent metadata")
    return record


def _reference(parent_order, record, checkpoint):
    body = parent_order.body
    return {
        "schema": RECEIPT_REFERENCE_SCHEMA,
        "parent_chain": body["chain"],
        "parent_order": parent_order.digest,
        "parent_sequence": body["sequence"],
        "parent_epoch": body["epoch"],
        "parent_configuration": body["configuration"],
        "application_height": record["application_height"],
        "checkpoint": checkpoint,
    }


def _candidate(ledger, parent_order, parent_history, checkpoint_digest, record):
    before = ledger.snapshot()
    candidate = ledger.candidate_parent_receipt(parent_order, parent_history, checkpoint_digest)
    if checkpoint_digest not in before["receipts"]:
        full = candidate["receipts"][checkpoint_digest]
        candidate["receipts"][checkpoint_digest] = _reference(
            parent_order, record, full["checkpoint"])
    return candidate


def candidate_compact_parent_receipt(
    ledger: ContinuityLedger,
    parent_order: Certificate,
    parent_history: EpochHistory,
    checkpoint_digest: str,
) -> dict:
    """Propose one compact receipt; only ordinary source APPLY makes it durable.

    Old full and existing compact receipts are preserved byte for byte. This
    function never migrates past state, deletes a second obligation, or accepts
    a receipt from an RPC acknowledgement alone.
    """
    if not isinstance(ledger, ContinuityLedger):
        raise ProtocolRejected("receipt reference requires an ordinary continuity ledger")
    record = _checked_record(parent_order, parent_history)
    return _candidate(ledger, parent_order, parent_history, checkpoint_digest, record)


def candidate_from_receipt_reference(
    ledger: ContinuityLedger,
    receipt: dict,
    parent_history: EpochHistory,
    checkpoint_digest: str,
) -> dict:
    """Resolve an exact v2 reference from pinned history, then verify anew."""
    if (not isinstance(ledger, ContinuityLedger)
            or not is_receipt_reference(receipt) or set(receipt) != REFERENCE_FIELDS
            or not isinstance(parent_history, EpochHistory)
            or receipt["parent_chain"] != parent_history.chain
            or not _hash(receipt["parent_order"])
            or not _hash(receipt["parent_configuration"])
            or type(receipt["parent_sequence"]) is not int or receipt["parent_sequence"] < 1
            or type(receipt["parent_epoch"]) is not int or receipt["parent_epoch"] < 0
            or type(receipt["application_height"]) is not int or receipt["application_height"] < 1
            or not isinstance(receipt["checkpoint"], dict)):
        raise ProtocolRejected("invalid compact parent receipt fields")
    parent_order = Certificate.from_dict(parent_history.order_record(receipt["parent_sequence"]))
    record = _checked_record(parent_order, parent_history)
    expected = _reference(parent_order, record, receipt["checkpoint"])
    if canonical(expected) != canonical(receipt):
        raise ProtocolRejected("compact receipt does not bind the exact verified parent APPLY")
    candidate = _candidate(ledger, parent_order, parent_history, checkpoint_digest, record)
    if canonical(candidate["receipts"].get(checkpoint_digest)) != canonical(receipt):
        raise ProtocolRejected("compact receipt differs from the exact source obligation")
    return candidate
