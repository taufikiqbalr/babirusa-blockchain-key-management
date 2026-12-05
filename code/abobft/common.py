"""Immutable signed envelopes, fixed-security configurations and test keys.

Cryptographic quorum verification proves which keys signed a statement. It does
not establish that those signers ran an agreement protocol. ``fixture_certificate``
is deliberately named: it must not be used as a replacement for BFT execution.
"""
from __future__ import annotations

from dataclasses import dataclass
from hashlib import sha256
import json
import re
from typing import Mapping

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey


class ProtocolRejected(ValueError):
    """An envelope or deterministic protocol operation is invalid."""


def canonical(value) -> bytes:
    try:
        return json.dumps(value, sort_keys=True, separators=(",", ":"),
                          allow_nan=False, ensure_ascii=True).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise ProtocolRejected("canonical finite JSON is required") from exc


def digest(value) -> str:
    return sha256(canonical(value)).hexdigest()


def _hex(value, size: int) -> bool:
    return isinstance(value, str) and bool(re.fullmatch(r"[0-9a-f]{%d}" % size, value))


@dataclass(frozen=True)
class Configuration:
    chain: str
    epoch: int
    members: tuple[str, ...]
    leader: str
    previous: str = ""

    def __post_init__(self):
        if (not isinstance(self.chain, str) or not self.chain
                or type(self.epoch) is not int or self.epoch < 0
                or not isinstance(self.members, tuple)
                or any(not isinstance(n, str) or not n for n in self.members)
                or len(self.members) < 4 or (len(self.members)-1) % 3
                or tuple(sorted(set(self.members))) != self.members
                or self.leader not in self.members
                or (self.previous != "" if self.epoch == 0 else not _hex(self.previous, 64))):
            raise ProtocolRejected("invalid canonical 3f+1 configuration")

    @property
    def fault_bound(self) -> int:
        return (len(self.members)-1)//3

    @property
    def quorum(self) -> int:
        return 2*self.fault_bound+1

    @property
    def digest(self) -> str:
        return digest(self.to_dict())

    def to_dict(self) -> dict:
        return dict(chain=self.chain, epoch=self.epoch, members=list(self.members),
                    leader=self.leader, previous=self.previous)

    @classmethod
    def from_dict(cls, value) -> Configuration:
        if not isinstance(value, dict) or set(value) != {"chain", "epoch", "members", "leader", "previous"}:
            raise ProtocolRejected("invalid configuration fields")
        if not isinstance(value["members"], list):
            raise ProtocolRejected("configuration members must be a list")
        return cls(value["chain"], value["epoch"], tuple(value["members"]), value["leader"], value["previous"])


@dataclass(frozen=True)
class Vote:
    node: str
    signature: str

    def __post_init__(self):
        if not isinstance(self.node, str) or not self.node or not _hex(self.signature, 128):
            raise ProtocolRejected("invalid vote")

    def to_dict(self):
        return dict(node=self.node, signature=self.signature)


def signature_message(purpose: str, body: dict) -> bytes:
    if not isinstance(purpose, str) or not re.fullmatch(r"[A-Z][A-Z_]{0,63}", purpose):
        raise ProtocolRejected("invalid certificate purpose")
    if not isinstance(body, dict):
        raise ProtocolRejected("certificate body must be an object")
    return b"abobft/prototype/v1\x00" + purpose.encode("ascii") + b"\x00" + canonical(body)


@dataclass(frozen=True)
class Certificate:
    purpose: str
    payload: str
    signatures: tuple[Vote, ...]

    def __post_init__(self):
        if not isinstance(self.payload, str) or not isinstance(self.signatures, tuple):
            raise ProtocolRejected("invalid immutable certificate")
        try:
            body = json.loads(self.payload)
        except (ValueError, TypeError) as exc:
            raise ProtocolRejected("malformed certificate JSON") from exc
        signature_message(self.purpose, body)
        if canonical(body).decode() != self.payload or any(not isinstance(v, Vote) for v in self.signatures):
            raise ProtocolRejected("certificate must use canonical JSON and votes")

    @property
    def body(self) -> dict:
        # Decoding prevents a caller from mutating a signed body in place.
        return json.loads(self.payload)

    @property
    def digest(self) -> str:
        # Different valid signer subsets certify the same content identity.
        return digest(dict(purpose=self.purpose, body=self.body))

    def to_dict(self) -> dict:
        return dict(purpose=self.purpose, body=self.body,
                    signatures=[v.to_dict() for v in self.signatures])

    @classmethod
    def from_dict(cls, value) -> Certificate:
        if not isinstance(value, dict) or set(value) != {"purpose", "body", "signatures"}:
            raise ProtocolRejected("invalid certificate fields")
        if not isinstance(value["signatures"], list):
            raise ProtocolRejected("invalid signatures container")
        votes = []
        for row in value["signatures"]:
            if not isinstance(row, dict) or set(row) != {"node", "signature"}:
                raise ProtocolRejected("invalid signature fields")
            votes.append(Vote(row["node"], row["signature"]))
        return cls(value["purpose"], canonical(value["body"]).decode(), tuple(votes))


def context_body(content: dict, config: Configuration) -> dict:
    if not isinstance(content, dict):
        raise ProtocolRejected("certificate content must be an object")
    body = json.loads(canonical(content))
    for key, value in dict(chain=config.chain, epoch=config.epoch, configuration=config.digest).items():
        if key in body and (type(body[key]) is not type(value) or body[key] != value):
            raise ProtocolRejected("certificate signing context mismatch")
        body[key] = value
    return body


def sign_vote(purpose: str, body: dict, node: str, key: Ed25519PrivateKey) -> Vote:
    return Vote(node, key.sign(signature_message(purpose, body)).hex())


def validate_registry(registry: Mapping[str, str]) -> dict[str, str]:
    """Own the pinned admission map; one key cannot impersonate many voters."""
    try:
        owned = dict(registry)
    except (TypeError, ValueError) as exc:
        raise ProtocolRejected("invalid pinned admission registry") from exc
    if (not owned or any(not isinstance(node,str) or not node or not _hex(key,64)
                         for node,key in owned.items())
            or len(set(owned.values())) != len(owned)):
        raise ProtocolRejected("admitted identities require distinct canonical public keys")
    return owned


def verify_certificate(cert: Certificate, config: Configuration,
                       registry: Mapping[str, str], purpose: str | None = None) -> dict:
    if not isinstance(cert, Certificate) or not isinstance(config, Configuration):
        raise ProtocolRejected("expected certificate and configuration")
    if purpose is not None and cert.purpose != purpose:
        raise ProtocolRejected("wrong certificate purpose")
    body = cert.body
    expected = dict(chain=config.chain, epoch=config.epoch, configuration=config.digest)
    if any(type(body.get(k)) is not type(v) or body.get(k) != v for k, v in expected.items()):
        raise ProtocolRejected("wrong certificate chain, epoch or configuration")
    signers = [v.node for v in cert.signatures]
    if (len(signers) != len(set(signers)) or len(signers) < config.quorum
            or not set(signers) <= set(config.members)):
        raise ProtocolRejected("certificate lacks a distinct authorized quorum")
    try:
        if len({registry[node] for node in config.members}) != len(config.members):
            raise ValueError("configuration aliases one public key as multiple voters")
        message = signature_message(cert.purpose, body)
        for vote in cert.signatures:
            raw = registry[vote.node]
            if not _hex(raw, 64):
                raise ValueError("invalid public key")
            Ed25519PublicKey.from_public_bytes(bytes.fromhex(raw)).verify(bytes.fromhex(vote.signature), message)
    except (KeyError, TypeError, ValueError, InvalidSignature) as exc:
        raise ProtocolRejected("invalid certificate signature") from exc
    return body


def fixture_keys(nodes, seed: int = 20261029) -> dict[str, Ed25519PrivateKey]:
    """PUBLIC deterministic test keys, unsuitable for deployment."""
    return {node: Ed25519PrivateKey.from_private_bytes(sha256(
        canonical(["abobft/public-test-key/v1", seed, node])).digest()) for node in nodes}


def public_registry(keys) -> dict[str, str]:
    return {node: key.public_key().public_bytes(serialization.Encoding.Raw,
        serialization.PublicFormat.Raw).hex() for node, key in keys.items()}


def fixture_certificate(purpose: str, content: dict, config: Configuration,
                        keys: Mapping[str, Ed25519PrivateKey], signers=None) -> Certificate:
    """Issue test attestations. This function does NOT run consensus.

    Tests can explicitly request undersized or unauthorized signer sets to
    verify rejection. Default signers are the first authorized quorum.
    """
    body = context_body(content, config)
    signers = config.members[:config.quorum] if signers is None else tuple(signers)
    return Certificate(purpose, canonical(body).decode(),
        tuple(sign_vote(purpose, body, node, keys[node]) for node in signers))
