"""Lazy, feasible committee/leader moves without objective access.

Ordering is an explicit structural heuristic: one-member blocks precede
two-member blocks; incoming nodes use increasing public latency/failure rank,
removed nodes use decreasing rank, and resulting leaders use increasing rank.
Canonical node identities break ties. This is not global objective ordering.
Only public rows and parent geometry are read; every yielded proposal still
requires its own paid objective evaluation in the caller.
"""
from itertools import combinations

from ..common import ProtocolRejected
from ..stage5c.search import _rank, _rows, feasible


def _choice(value):
    if not isinstance(value, (tuple, list)) or len(value) != 2:
        return None
    members, leader = value
    if (not isinstance(members, (tuple, list)) or not members
            or any(type(node) is not str or not node for node in members)
            or type(leader) is not str):
        return None
    members = tuple(members)
    if members != tuple(sorted(set(members))) or leader not in members:
        return None
    return members, leader


def is_local_neighbor(recipient, candidate):
    """Exact shared one-change geometry, assuming feasible public choices.

    The old neighborhood changes only a leader on the same committee, or
    replaces one member while retaining the old leader. If that member was the
    old leader, it elects the incoming member automatically. Malformed choices
    and the unchanged recipient are not neighbors. Availability/domain checks
    belong to the caller because this predicate deliberately takes no rows.
    """
    recipient, candidate = _choice(recipient), _choice(candidate)
    if recipient is None or candidate is None:
        return False
    members, leader = recipient
    changed, next_leader = candidate
    if len(members) != len(changed):
        return False
    if members == changed:
        return leader != next_leader
    removed, imported = set(members) - set(changed), set(changed) - set(members)
    if len(removed) != 1 or len(imported) != 1:
        return False
    return next_leader == (next(iter(imported)) if leader in removed else leader)


def _context(recipient, rows, cap, donor=None):
    if type(cap) is not int or cap < 1:
        raise ProtocolRejected("coupled operator requires a positive integer domain cap")
    recipient = _choice(recipient)
    donor_choice = None if donor is None else _choice(donor)
    if recipient is None or donor is not None and donor_choice is None:
        raise ProtocolRejected("coupled operator requires canonical committee/leader parents")
    public = _rows(rows)
    size = len(recipient[0])
    if not feasible(*recipient, public, size, cap):
        raise ProtocolRejected("coupled operator recipient is infeasible")
    if donor_choice is not None and not feasible(*donor_choice, public, size, cap):
        raise ProtocolRejected("coupled operator donor is infeasible or has another size")
    return recipient, donor_choice, public


def _candidates(recipient, donor, public, cap):
    members, _ = recipient
    own = set(members)
    if donor is None:
        incoming = [node for node in public if node not in own and public[node]["available"]]
        outgoing = list(members)
    else:
        incoming = list(set(donor[0]) - own)
        outgoing = list(own - set(donor[0]))
    # Sorting individual axes is linear storage; combinations remain lazy.
    incoming.sort(key=lambda node: _rank(node, public))
    outgoing.sort(key=lambda node: (-_rank(node, public)[0], node))
    for amount in (1, 2):
        if min(len(incoming), len(outgoing)) < amount:
            continue
        for imported in combinations(incoming, amount):
            for removed in combinations(outgoing, amount):
                changed = tuple(sorted((own - set(removed)) | set(imported)))
                for leader in sorted(changed, key=lambda node: _rank(node, public)):
                    candidate = changed, leader
                    if (candidate == recipient or candidate == donor
                            or is_local_neighbor(recipient, candidate)):
                        continue
                    if feasible(*candidate, public, len(members), cap):
                        yield candidate


def cooperative_candidates(recipient, donor, rows, cap):
    """Yield true nonlocal donations from two feasible paid parent geometries.

    Each proposal imports one or two donor-exclusive nodes and removes the same
    number of recipient-exclusive nodes. All resulting feasible leaders are
    considered. Exact parent endpoints and actual local neighbors are omitted.
    The generator knows no parent score, objective, evaluation result or family
    history; the caller owns paid ancestry and evaluation accounting.
    """
    if donor is None:
        raise ProtocolRejected("cooperative operator requires a donor parent")
    recipient, donor, public = _context(recipient, rows, cap, donor)
    yield from _candidates(recipient, donor, public, cap)


def generic_coupled_candidates(recipient, rows, cap):
    """Donor-independent radius-one/two coupled moves for a strong control.

    It shares the same ordering, feasibility and true-N1 exclusion. Incoming
    nodes may be any available outsider; no other family supplies information.
    """
    recipient, _, public = _context(recipient, rows, cap)
    yield from _candidates(recipient, None, public, cap)
