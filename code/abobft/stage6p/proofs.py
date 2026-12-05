"""Bounded receipt overlap hints over existing authoritative ordered history."""
from copy import deepcopy
import re
from time import process_time_ns

from abobft.common import Certificate, ProtocolRejected, canonical, digest
from abobft.stage6l.proofs import (PREFIX_SCHEMA, MAX_KNOWN_PREFIXES, MAX_PREFIX_BYTES,
    _history, _roots, build_known_prefixes)
from abobft.stage6m.proofs import durable_prefixes

P_LADDER_SCHEMA = "abobft-known-prefixes/v2"
MAX_LADDER_POINTS = 8
_ERRORS = (ProtocolRejected, KeyError, TypeError, ValueError, AttributeError, IndexError)


def decode_ladder(value, genesis_by_chain):
    """Copy strict bounded advisory points; malformed input grants no omission."""
    try:
        roots = _roots(genesis_by_chain)
        if (type(value) is not dict or set(value) != {"schema", "chains"}
                or value["schema"] != P_LADDER_SCHEMA or type(value["chains"]) is not dict
                or not 1 <= len(value["chains"]) <= MAX_KNOWN_PREFIXES):
            return None
        for chain, points in value["chains"].items():
            if (type(chain) is not str or chain not in roots or type(points) is not list
                    or not 1 <= len(points) <= MAX_LADDER_POINTS):
                return None
            previous = 2**63
            for point in points:
                if (type(point) is not dict or set(point) != {"sequence", "head"}
                        or type(point["sequence"]) is not int or not 0 <= point["sequence"] < previous
                        or type(point["head"]) is not str
                        or re.fullmatch("[0-9a-f]{64}", point["head"]) is None):
                    return None
                previous = point["sequence"]
        return deepcopy(value) if len(canonical(value)) <= MAX_PREFIX_BYTES else None
    except _ERRORS:
        return None


def ladder_tips(value, genesis_by_chain):
    decoded = decode_ladder(value, genesis_by_chain)
    if decoded is None:
        return None
    return {"schema": PREFIX_SCHEMA,
            "chains": {chain: points[0] for chain, points in decoded["chains"].items()}}


def build_frontier_ladder(histories, genesis_by_chain, registry):
    """Read tip and geometric predecessors without an index or retained result."""
    try:
        tips = build_known_prefixes(histories, genesis_by_chain, registry)
        if tips is None:
            return None
        roots = _roots(genesis_by_chain)
        chains = {}
        for chain, tip in tips["chains"].items():
            history = _history(histories, roots, registry, chain)
            sequence = tip["sequence"]
            positions = sorted({sequence, 0, *(max(0, sequence - distance)
                for distance in (1, 2, 4, 8, 16, 32))}, reverse=True)
            points = []
            for position in positions:
                if position == sequence:
                    head = tip["head"]
                elif position == 0:
                    head = digest({"genesis": roots[chain].digest})
                else:
                    record = Certificate.from_dict(history.order_record(position))
                    if (record.purpose != "ORDER" or record.body.get("chain") != chain
                            or type(record.body.get("sequence")) is not int or record.body["sequence"] != position):
                        return None
                    head = record.digest
                points.append({"sequence": position, "head": head})
            chains[chain] = points
        result = {"schema": P_LADDER_SCHEMA, "chains": chains}
        return result if decode_ladder(result, genesis_by_chain) is not None else None
    except _ERRORS:
        return None


def durable_ladder(runtime):
    """The caller holds the ordinary lock and the M durable-book contract."""
    started = process_time_ns()
    runtime.recovery_counters["receipt_frontier_build_calls"] += 1
    tips = durable_prefixes(runtime)  # Includes fatal/stop and durability guards.
    if tips is None:
        runtime.recovery_counters["receipt_frontier_unavailable"] += 1
        return None
    ladder = build_frontier_ladder(runtime.adapter.proofs, runtime.evidence_book.genesis,
                                   runtime.adapter.registry)
    runtime.recovery_counters["receipt_frontier_build_cpu_ns"] += process_time_ns() - started
    if ladder is None:
        runtime.recovery_counters["receipt_frontier_v1_fallbacks"] += 1
        return tips
    runtime.recovery_counters["receipt_frontier_built_points"] += sum(map(len, ladder["chains"].values()))
    return ladder


def matching_overlap(value, histories, genesis_by_chain, registry):
    """Select highest exact historical matches; never accept a claimed range.

    Conflicting in-range points make the whole optional post-filter uncertain.
    Ahead points are ordinary unverified transport hints, not authority.
    """
    decoded = decode_ladder(value, genesis_by_chain)
    if decoded is None:
        return None
    try:
        roots = _roots(genesis_by_chain)
        result = ladder_tips(decoded, genesis_by_chain)
        for chain, points in decoded["chains"].items():
            if chain not in histories:
                continue
            history = _history(histories, roots, registry, chain)
            best = None
            for point in points:
                position = point["sequence"]
                if position > history.sequence:
                    continue
                if position == 0:
                    head = digest({"genesis": roots[chain].digest})
                else:
                    record = Certificate.from_dict(history.order_record(position))
                    if (record.purpose != "ORDER" or record.body.get("chain") != chain
                            or type(record.body.get("sequence")) is not int or record.body["sequence"] != position):
                        return None
                    head = record.digest
                if point["head"] != head:
                    return None
                if best is None:
                    best = point
            if best is not None:
                result["chains"][chain] = deepcopy(best)
        return result
    except _ERRORS:
        return None
