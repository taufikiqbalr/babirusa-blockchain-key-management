"""Explicit bounded request-negotiation wire format; vectors confer no authority."""
from copy import deepcopy
import re

from abobft.common import Certificate, ProtocolRejected, canonical, digest
from abobft.stage6l.proofs import (PREFIX_SCHEMA, MAX_KNOWN_PREFIXES, MAX_PREFIX_BYTES,
    build_known_prefixes, select_receipt_suffix)

REQUEST_SUFFIX_SCHEMA = 'abobft-request-suffix/v1'
MAX_CHALLENGE_BYTES = MAX_PREFIX_BYTES + 512


def allows_suffix(value):
    return type(value) is dict and set(value) == {'schema'} and value['schema'] == REQUEST_SUFFIX_SCHEMA


def _decode_vector(vector, genesis_by_chain):
    if (type(genesis_by_chain) is not dict or type(vector) is not dict
            or set(vector) != {'schema', 'chains'} or vector['schema'] != PREFIX_SCHEMA
            or type(vector['chains']) is not dict or len(vector['chains']) > MAX_KNOWN_PREFIXES
            or len(canonical(vector)) > MAX_PREFIX_BYTES):
        return None
    for chain, point in vector['chains'].items():
        if (type(chain) is not str or chain not in genesis_by_chain or type(point) is not dict
                or set(point) != {'sequence', 'head'} or type(point['sequence']) is not int
                or not 0 <= point['sequence'] <= 2**63 - 1 or type(point['head']) is not str
                or re.fullmatch('[0-9a-f]{64}', point['head']) is None):
            return None
    return deepcopy(vector)


def decode_challenge(value, checkpoint_digest, genesis_by_chain):
    """Return a copied bounded vector, or None to send ordinary full evidence."""
    try:
        if (type(value) is not dict or set(value) != {'schema', 'proof_required', 'checkpoint_digest', 'known_prefixes'}
                or value['schema'] != REQUEST_SUFFIX_SCHEMA or value['proof_required'] is not True
                or type(value['checkpoint_digest']) is not str or value['checkpoint_digest'] != checkpoint_digest
                or re.fullmatch('[0-9a-f]{64}', checkpoint_digest) is None
                or len(canonical(value)) > MAX_CHALLENGE_BYTES or type(genesis_by_chain) is not dict):
            return None
        return _decode_vector(value['known_prefixes'], genesis_by_chain)
    except (ProtocolRejected, KeyError, TypeError, ValueError, AttributeError):
        return None


def durable_prefixes(runtime):
    """Read under runtime.lock only, after ordinary successful persistence."""
    if runtime.fatal_error is not None or runtime.stop_event.is_set():
        raise ProtocolRejected('node stopped; no durable proof frontier advertised')
    book, journal = getattr(runtime, 'evidence_book', None), getattr(runtime, 'proof_journal', None)
    if (book is None or journal is None or getattr(book, 'journal', None) is not journal
            or getattr(book, 'adapter', None) is not runtime.adapter
            or getattr(book, 'replica', None) is not runtime.replica
            or runtime.adapter.proofs.get(runtime.adapter.history.chain) is not runtime.adapter.history):
        return None
    return build_known_prefixes(runtime.adapter.proofs, book.genesis, runtime.adapter.registry)


def challenge_prefixes(runtime, sender_known_prefixes):
    """Fresh parent tips, lowered only to independently matching overlap heads.

    Caller holds runtime.lock. No caller claim changes parent history. Returning
    a lower advisory tip merely lets the source omit more already-known rows;
    the ordinary L selector still checks every omitted signer subset anew.
    """
    known = durable_prefixes(runtime)
    if known is None:
        return None
    try:
        sender = _decode_vector(sender_known_prefixes, runtime.evidence_book.genesis)
    except (ProtocolRejected, KeyError, TypeError, ValueError, AttributeError):
        sender = None
    if sender is None:
        return known
    for chain, point in sender['chains'].items():
        if chain not in known['chains'] or point['sequence'] >= known['chains'][chain]['sequence']:
            continue
        try:
            history = runtime.adapter.proofs[chain]
            if point['sequence'] == 0:
                wanted = digest({'genesis': history.genesis.digest})
            else:
                certificate = Certificate.from_dict(history.order_record(point['sequence']))
                if (certificate.purpose != 'ORDER' or certificate.body.get('chain') != chain
                        or type(certificate.body.get('sequence')) is not int
                        or certificate.body['sequence'] != point['sequence']):
                    continue
                wanted = certificate.digest
            if wanted == point['head']:
                known['chains'][chain] = dict(point)
        except (ProtocolRejected, KeyError, TypeError, ValueError, AttributeError, IndexError):
            continue
    return known


def checkpoint_shape(certificate):
    """Mirror existing checkpoint container constraints before a transport hint.

    Historical configuration, signatures, source APPLY and payload validity are
    still decided by the ordinary verifier, never by this container check.
    """
    body = certificate.body
    fields = {'chain', 'epoch', 'configuration', 'destination_chain', 'source_order',
        'application_height', 'previous_checkpoint', 'operation_ids', 'payload_root'}
    if (certificate.purpose != 'CHECKPOINT' or set(body) != fields or type(body['epoch']) is not int
            or body['epoch'] < 0 or type(body['application_height']) is not int or body['application_height'] < 1
            or type(body['chain']) is not str or not body['chain'] or type(body['destination_chain']) is not str
            or not body['destination_chain'] or body['destination_chain'] == body['chain']):
        raise ProtocolRejected('invalid checkpoint negotiation container')
    for key in ('configuration', 'source_order', 'payload_root'):
        if type(body[key]) is not str or re.fullmatch('[0-9a-f]{64}', body[key]) is None:
            raise ProtocolRejected('invalid checkpoint negotiation digest')
    if type(body['previous_checkpoint']) is not str or (body['previous_checkpoint'] != ''
            and re.fullmatch('[0-9a-f]{64}', body['previous_checkpoint']) is None):
        raise ProtocolRejected('invalid checkpoint negotiation predecessor')
    ids = body['operation_ids']
    if (type(ids) is not list or not ids or any(type(identity) is not str or not identity for identity in ids)
            or ids != sorted(set(ids))):
        raise ProtocolRejected('invalid checkpoint negotiation identities')
