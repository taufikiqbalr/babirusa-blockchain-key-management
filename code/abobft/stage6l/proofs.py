"""Bounded transport hints, never proof authority or a verification cache.

The full ordinary evidence exporter runs first. A hint only removes an exact
already-known prefix; every potentially omitted signer subset is verified
again. Any malformed/conflicting/unverified row returns the complete original
stream so the ordinary receiver sees and rejects it normally.
"""
from copy import deepcopy
import re
from time import process_time_ns

from abobft.common import Certificate, Configuration, ProtocolRejected, canonical, digest, verify_certificate
from abobft.continuity import EpochHistory

PREFIX_SCHEMA = 'abobft-known-prefixes/v1'
MAX_KNOWN_PREFIXES = 64
MAX_PREFIX_BYTES = 16384
MAX_RECEIPT_RECORDS = 4096


def _roots(genesis_by_chain):
    if type(genesis_by_chain) is not dict or not 1 <= len(genesis_by_chain) <= MAX_KNOWN_PREFIXES:
        raise ProtocolRejected('unsupported pinned prefix roots')
    result = {}
    for chain, raw in genesis_by_chain.items():
        root = raw if type(raw) is Configuration else Configuration.from_dict(raw)
        if type(chain) is not str or root.chain != chain:
            raise ProtocolRejected('prefix root chain differs')
        result[chain] = root
    return result


def _history(histories, roots, registry, chain):
    history = histories.get(chain)
    if (type(history) is not EpochHistory or chain not in roots or history.chain != chain
            or history.genesis != roots[chain] or canonical(history.registry) != canonical(registry)):
        raise ProtocolRejected('prefix has no pinned authoritative history')
    return history


def build_known_prefixes(histories, genesis_by_chain, registry):
    """Read authoritative histories afresh; caller holds the durable runtime lock.

    Returning None selects the exact legacy request for unsupported layouts.
    This function never reads telemetry, pending slots, peer cursors or caches.
    """
    try:
        roots = _roots(genesis_by_chain)
        if type(histories) is not dict or not set(histories) <= set(roots):
            return None
        chains = {}
        for chain in sorted(histories):
            history = _history(histories, roots, registry, chain)
            sequence = history.sequence
            if type(sequence) is not int or sequence < 0:
                return None
            head = history.log_head
            if type(head) is not str or re.fullmatch('[0-9a-f]{64}', head) is None:
                return None
            chains[chain] = {'sequence': sequence, 'head': head}
        result = {'schema': PREFIX_SCHEMA, 'chains': chains}
        return result if len(canonical(result)) <= MAX_PREFIX_BYTES else None
    except (ProtocolRejected, KeyError, TypeError, ValueError, AttributeError, IndexError):
        return None


def _decode(value, roots):
    if (type(value) is not dict or set(value) != {'schema', 'chains'} or value['schema'] != PREFIX_SCHEMA
            or type(value['chains']) is not dict or len(value['chains']) > MAX_KNOWN_PREFIXES
            or len(canonical(value)) > MAX_PREFIX_BYTES):
        raise ProtocolRejected('malformed prefix vector')
    result = {}
    for chain, point in value['chains'].items():
        if (type(chain) is not str or chain not in roots or type(point) is not dict
                or set(point) != {'sequence', 'head'} or type(point['sequence']) is not int
                or not 0 <= point['sequence'] <= 2**63 - 1 or type(point['head']) is not str
                or re.fullmatch('[0-9a-f]{64}', point['head']) is None):
            raise ProtocolRejected('malformed prefix position')
        result[chain] = point
    return result


def select_receipt_suffix(records, known_prefixes, histories, genesis_by_chain, registry):
    """Return {'records', 'stats', 'fallback_reason'} without mutating any input.

    Full fallback returns the original stream unchanged. A selected suffix is
    independently copied before the runtime lock is released. Byte accounting
    belongs to ordinary transport telemetry or an untimed offline comparison;
    this method does not serialize whole streams for diagnostic counters.
    """
    started = process_time_ns()
    stats = dict(candidate_records=len(records) if type(records) is list else 0,
        kept_records=len(records) if type(records) is list else 0, omitted_records=0, matched_chains=0,
        verification_calls=0, verification_cpu_ns=0, selection_cpu_ns=0, fallbacks=0)

    def finish(result, reason=None):
        stats['kept_records'] = len(result) if type(result) is list else 0
        stats['omitted_records'] = stats['candidate_records'] - stats['kept_records']
        stats['fallbacks'] = int(reason is not None)
        stats['selection_cpu_ns'] = process_time_ns() - started
        return {'records': result, 'stats': stats, 'fallback_reason': reason}

    try:
        roots = _roots(genesis_by_chain)
        points = _decode(known_prefixes, roots)
        if type(records) is not list or len(records) > MAX_RECEIPT_RECORDS or type(histories) is not dict:
            raise ProtocolRejected('unsupported exported proof stream')
        matched = {}
        for chain, point in points.items():
            try:
                history = _history(histories, roots, registry, chain)
                sequence = point['sequence']
                if sequence > history.sequence:
                    continue
                if sequence == 0:
                    wanted = digest({'genesis': roots[chain].digest})
                else:
                    certificate = Certificate.from_dict(history.order_record(sequence))
                    if (certificate.purpose != 'ORDER' or certificate.body.get('chain') != chain
                            or type(certificate.body.get('sequence')) is not int
                            or certificate.body['sequence'] != sequence):
                        raise ProtocolRejected('authoritative prefix position differs')
                    wanted = certificate.digest
                if point['head'] == wanted:
                    matched[chain] = sequence
            except (ProtocolRejected, KeyError, TypeError, ValueError, AttributeError, IndexError):
                # Unknown/missing histories are not a reason to omit any rows.
                continue
        stats['matched_chains'] = len(matched)
        selected, seen = [], {}
        for row in records:
            if type(row) is not dict or set(row) != {'chain', 'certificate'}:
                raise ProtocolRejected('malformed exported record')
            chain = row['chain']
            certificate = Certificate.from_dict(row['certificate'])
            sequence = certificate.body.get('sequence')
            if (type(chain) is not str or chain not in roots or certificate.purpose != 'ORDER'
                    or certificate.body.get('chain') != chain or type(sequence) is not int or sequence < 1
                    or type(certificate.body.get('epoch')) is not int or certificate.body['epoch'] < 0):
                raise ProtocolRejected('malformed exported ORDER position')
            key = (chain, sequence)
            if key in seen and Certificate.from_dict(seen[key]).digest != certificate.digest:
                raise ProtocolRejected('conflicting exported positions')
            seen[key] = row['certificate']
            if sequence > matched.get(chain, 0):
                selected.append(row)
                continue
            history = _history(histories, roots, registry, chain)
            authoritative = Certificate.from_dict(history.order_record(sequence))
            if authoritative.digest != certificate.digest:
                raise ProtocolRejected('omitted exported content differs from authoritative history')
            config = history.configuration_for(certificate.body['epoch'])
            verify_started = process_time_ns()
            stats['verification_calls'] += 1
            try:
                verify_certificate(certificate, config, registry, purpose='ORDER')
            finally:
                stats['verification_cpu_ns'] += process_time_ns() - verify_started
        if len(selected) == len(records):
            return finish(records)
        return finish(deepcopy(selected))
    except (ProtocolRejected, KeyError, TypeError, ValueError, AttributeError, IndexError) as exc:
        return finish(records, type(exc).__name__ + ': ' + str(exc))
