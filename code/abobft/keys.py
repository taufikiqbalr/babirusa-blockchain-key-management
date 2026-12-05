"""Owner-authorized key records; separate P-256 signing/communication roles.

These retain the Li-profile role separation. Versioned rotation and irreversible
revocation are explicit application extensions, not newly invented cryptography.
Public deterministic fixture owners are exclusively for reproducible tests.
"""
from __future__ import annotations

from copy import deepcopy
from hashlib import sha256
from math import isfinite

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec

from .common import ProtocolRejected, canonical


_ORDER = 0xFFFFFFFF00000000FFFFFFFFFFFFFFFFBCE6FAADA7179E84F3B9CAC2FC632551
_DOMAIN = b"abobft/key-operation/v1\x00"
_FIELDS = {"operation_id", "owner_id", "owner_public", "source_chain", "version",
           "previous_version", "kind", "communication_public", "issued_ms", "signature"}


def _private(material: bytes):
    return ec.derive_private_key(int.from_bytes(sha256(material).digest(), "big") % (_ORDER-1)+1,
                                 ec.SECP256R1())


def _public(key) -> str:
    return key.public_bytes(serialization.Encoding.X962, serialization.PublicFormat.CompressedPoint).hex()


def verify_operation(operation: dict) -> None:
    if not isinstance(operation, dict) or set(operation) != _FIELDS:
        raise ProtocolRejected("invalid key-operation fields")
    op = operation
    if (any(not isinstance(op[k], str) or not op[k] for k in
            ("operation_id", "owner_id", "owner_public", "source_chain", "signature"))
            or type(op["version"]) is not int or op["version"] < 1
            or type(op["previous_version"]) is not int or op["previous_version"] != op["version"]-1
            or not isinstance(op["kind"],str) or op["kind"] not in {"register", "rotate", "revoke"}
            or (op["kind"] == "register") != (op["version"] == 1)
            or type(op["issued_ms"]) not in (float, int)
            or not isfinite(op["issued_ms"]) or op["issued_ms"] < 0):
        raise ProtocolRejected("invalid key-operation context")
    try:
        public = bytes.fromhex(op["owner_public"])
        signature = bytes.fromhex(op["signature"])
        if len(public) != 33 or public.hex() != op["owner_public"] or signature.hex() != op["signature"]:
            raise ValueError("noncanonical operation key/signature")
        if op["owner_id"] != sha256(b"abobft/owner/v1\x00"+public).hexdigest():
            raise ValueError("owner/key mismatch")
        if op["kind"] == "revoke":
            if op["communication_public"] is not None:
                raise ValueError("revocation requires a tombstone")
        else:
            communication = bytes.fromhex(op["communication_public"])
            if len(communication) != 33 or communication.hex() != op["communication_public"]:
                raise ValueError("invalid communication key")
            ec.EllipticCurvePublicKey.from_encoded_point(ec.SECP256R1(), communication)
        body = {k:v for k,v in op.items() if k != "signature"}
        ec.EllipticCurvePublicKey.from_encoded_point(ec.SECP256R1(), public).verify(
            signature, _DOMAIN+canonical(body), ec.ECDSA(hashes.SHA256()))
    except (ValueError, TypeError, InvalidSignature) as exc:
        raise ProtocolRejected("invalid owner-authorized key operation") from exc


class KeyOwner:
    def __init__(self, seed: int, source_chain: str, slot: int):
        self.context = canonical(["abobft/public-fixture-owner/v1", seed, source_chain, slot])
        self.source_chain = source_chain
        self.signing = _private(self.context+b"/signing")
        self.public = _public(self.signing.public_key())
        self.owner_id = sha256(b"abobft/owner/v1\x00"+bytes.fromhex(self.public)).hexdigest()
        self.version = 0
        self.revoked = False

    def operation(self, operation_id: str, issued_ms: float, kind: str | None = None) -> dict:
        if self.revoked:
            raise ProtocolRejected("revoked fixture identity cannot be resurrected")
        version = self.version+1
        kind = kind or ("register" if version == 1 else "rotate")
        communication = None if kind == "revoke" else _public(
            _private(self.context+b"/communication/"+str(version).encode()).public_key())
        body = dict(operation_id=operation_id, owner_id=self.owner_id, owner_public=self.public,
                    source_chain=self.source_chain, version=version, previous_version=self.version,
                    kind=kind, communication_public=communication, issued_ms=float(issued_ms))
        operation = dict(body, signature=self.signing.sign(_DOMAIN+canonical(body),
            ec.ECDSA(hashes.SHA256(), deterministic_signing=True)).hex())
        verify_operation(operation)
        self.version, self.revoked = version, kind == "revoke"
        return operation


def apply_operations(state: dict, operations: list[dict], source_chain: str | None = None) -> dict:
    """Return an atomic candidate state; retain all original operation identities.

    Duplicate delivery is idempotent for the exact same signed operation. A
    cumulative certified checkpoint can bring older operations after a later
    version; originals remain recorded without rolling the current key backward.
    """
    if not isinstance(state, dict) or not isinstance(operations, list):
        raise ProtocolRejected("invalid key-state update")
    new = deepcopy(state)
    records = new.setdefault("key_records", {})
    originals = new.setdefault("operations", {})
    if not isinstance(records, dict) or not isinstance(originals, dict):
        raise ProtocolRejected("invalid persisted key state")
    seen = {}
    # Validate the complete batch before changing any supplied state.
    for op in operations:
        verify_operation(op)
        if source_chain is not None and op["source_chain"] != source_chain:
            raise ProtocolRejected("key update sent to wrong authoritative chain")
        oid, owner = op["operation_id"], op["owner_id"]
        if oid in seen and seen[oid] != op:
            raise ProtocolRejected("conflicting original operation identifier")
        seen[oid] = op
        if oid in originals:
            if originals[oid] != op:
                raise ProtocolRejected("conflicting original operation identifier")
            continue
        # Reject alternate signed operations for a previously represented owner
        # version even if a malicious owner changes the original-operation ID.
        if any(old["owner_id"] == owner and old["version"] == op["version"] and old != op
               for old in originals.values()):
            raise ProtocolRejected("conflicting owner version")
        old = records.get(owner)
        if source_chain is not None:
            # This prototype preserves every authoritative operation rather
            # than dropping expired local requests: require enrollment and
            # contiguous owner versions at the originating chain.
            expected_version = 1 if old is None else old["version"]+1
            if op["version"] != expected_version:
                raise ProtocolRejected("authoritative key versions must be contiguous from registration")
        if old is not None:
            if old["source_chain"] != op["source_chain"]:
                raise ProtocolRejected("owner changed authoritative chain")
            if old["kind"] == "revoke" and op["version"] > old["version"]:
                raise ProtocolRejected("revoked owner identity")
            if op["version"] == old["version"] and old != op:
                raise ProtocolRejected("conflicting owner version")
        originals[oid] = deepcopy(op)
        if old is None or op["version"] > old["version"]:
            records[owner] = deepcopy(op)
    return new
