"""One-signer authenticated PBFT envelopes; no quorum-issuing shortcut."""
from __future__ import annotations

import json
import re

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from ..common import ProtocolRejected, canonical


def _message(kind,body,sender):
    if (not isinstance(kind,str) or not re.fullmatch(r"[A-Z][A-Z_]{0,47}",kind)
            or not isinstance(body,dict) or not isinstance(sender,str) or not sender):
        raise ProtocolRejected("invalid BFT envelope context")
    return b"abobft/stage2/wire/v1\x00"+canonical(dict(kind=kind,body=body,sender=sender))


def sign_message(kind,body,node,key):
    # Own the body before signing, so mutating the caller's object cannot change
    # a queued vote without invalidating its signature.
    message=_message(kind,body,node)
    owned=json.loads(canonical(body))
    return dict(kind=kind,body=owned,sender=node,signature=key.sign(message).hex())


def verify_message(message,registry):
    if not isinstance(message,dict) or set(message) != {"kind","body","sender","signature"}:
        raise ProtocolRejected("invalid BFT envelope fields")
    try:
        sender=message["sender"]
        signature=message["signature"]
        if not isinstance(signature,str) or not re.fullmatch(r"[0-9a-f]{128}",signature):
            raise ValueError("invalid BFT signature")
        public=registry[sender]
        if not isinstance(public,str) or not re.fullmatch(r"[0-9a-f]{64}",public):
            raise ValueError("invalid admitted public key")
        Ed25519PublicKey.from_public_bytes(bytes.fromhex(public)).verify(bytes.fromhex(signature),
            _message(message["kind"],message["body"],sender))
    except (KeyError,TypeError,ValueError,InvalidSignature) as exc:
        raise ProtocolRejected("invalid authenticated BFT message") from exc
    return json.loads(canonical(message["body"]))
