"""A separate synthetic topology-aware PBFT-style committee objective.

This model is supplementary to the unchanged historical forecast. It is not
measured service, a calibrated latency predictor, a new consensus protocol, or
a Byzantine-fault probability. All inputs, including link delays and observed
independent node failure probabilities, are public synthetic observations.

For committee C, leader l, quorum q=3 and an available subset A containing l,
let d(i,j) be one-way delay, with d(i,i)=0. The no-processing-delay schedule is

    p_i = d(l,i)
    a_i = qth({p_j + d(j,i) : j in A})       PREPARE quorum
    b_i = qth({a_j + d(j,i) : j in A})       COMMIT quorum
    c_i = qth({b_j + d(j,i) : j in A})       stable ORDER-vote quorum
    T(A) = qth({c_i : i in A}).

Every round waits for a genuine model quorum; a sender's own message has zero
link delay. This deliberately omits processing, retransmission, view changes,
cryptography and real protocol execution. It exposes member/leader/link
interactions without inserting an optimizer-specific valley or reward.

The exact independent success probability is P=(1-f_l)*Pr(S>=q-1), where S is
the Poisson-binomial count among other members. Enumerating at most eight
leader-up subsets gives W=sum_A Pr(A)*T(A) over successful subsets. A declared
independent-attempt retry proxy is (W+(1-P)*timeout)/max(P,success_floor).
The floor is a finite modeling cap, not evidence that a failed quorum works.
Symmetric member replacement and leader-change costs are amortized over eight
declared orders and added once. No fitness values or candidate results persist
inside the model between calls.
"""
from __future__ import annotations

from collections import Counter
from copy import deepcopy
from hashlib import sha256
import math
import random

from ..common import Configuration, ProtocolRejected, canonical


SCHEMA = "abobft-topology-pbft-proxy/v1"
PROFILES = ("uniform", "geometric", "clustered", "directed")
SCOPE = ("public synthetic topology/retry engineering proxy; not measured service, "
         "calibration, Byzantine probability or consensus/security proof")
_MODEL = dict(schema=SCHEMA, quorum_rounds="proposal-prepare-commit-stable_order",
    attempt_timeout_ms=100.0, success_floor=1e-6, handover_base_ms=4.0,
    replacement_ms=2.0, leader_change_ms=1.0, amortization_orders=8, scope=SCOPE)


def _number(value, name, *, positive=False):
    try:
        valid = (type(value) in (int, float) and math.isfinite(value)
                 and value >= 0 and not (positive and value == 0))
    except OverflowError:
        valid = False
    if not valid:
        raise ProtocolRejected("invalid finite topology " + name)
    return float(value)


def _seed(profile, seed, role):
    return int.from_bytes(sha256(canonical([SCHEMA, profile, seed, role])).digest()[:8], "big")


def make_case(profile, seed):
    """Create a fresh N16/n4 case with exactly 1,024 feasible states.

    Four fixed admission domains each contain four currently available nodes;
    cap=1 requires one member per domain. Profiles are ordinary homogeneous,
    geometric, clustered and directed-delay networks. They share all objective
    constants. The local RNG neither reads nor changes global random state.
    """
    if profile not in PROFILES or type(seed) is not int:
        raise ProtocolRejected("known topology profile and integer seed required")
    rng = random.Random(_seed(profile, seed, "public-network"))
    nodes = [f"v{i:02d}" for i in range(16)]
    centers = ((.15, .15), (.85, .15), (.15, .85), (.85, .85))
    positions = {}
    for i, node in enumerate(nodes):
        if profile == "clustered":
            x, y = centers[i // 4]
            positions[node] = (min(1., max(0., x + rng.uniform(-.1, .1))),
                               min(1., max(0., y + rng.uniform(-.1, .1))))
        else:
            positions[node] = (rng.random(), rng.random())
    egress = {node: rng.uniform(0., 5.) for node in nodes}
    ingress = {node: rng.uniform(0., 5.) for node in nodes}
    matrix = {node: {} for node in nodes}
    for i, source in enumerate(nodes):
        for j, target in enumerate(nodes):
            if source == target:
                matrix[source][target] = 0.0
            elif profile == "uniform":
                matrix[source][target] = 5.0
            elif profile == "directed":
                matrix[source][target] = (1. + 8.*math.dist(positions[source], positions[target])
                    + egress[source] + ingress[target] + rng.uniform(0., 1.5))
            elif j < i:
                matrix[source][target] = matrix[target][source]
            else:
                scale = 12. if profile == "clustered" else 8.
                jitter = rng.uniform(0., 1.) if profile == "clustered" else 0.
                matrix[source][target] = 1. + scale*math.dist(positions[source], positions[target]) + jitter
    rows = []
    for i, node in enumerate(nodes):
        failure = (rng.uniform(.01, .05) if profile == "clustered" else
                   rng.uniform(.01, .08) if profile == "directed" else 0.)
        # Client RTT is a public ranking feature, separate from peer delays.
        rtt = 10. if profile == "uniform" else 2.*(1. + 8.*math.dist((-.25, .5), positions[node]))
        rows.append(dict(node=node, domain=i // 4, available=True,
            rtt_ms=rtt, failure_rate=failure, position=list(positions[node])))
    active = Configuration("topology", 0, ("v00", "v04", "v08", "v12"), "v00", "")
    snapshot = dict(chain=active.chain, nodes=deepcopy(rows), latency_ms=matrix,
        public_seed=seed, latency_scope="one-way public synthetic link delay in milliseconds",
        failure_scope="independent per-attempt node unavailability; not Byzantine behavior")
    return dict(snapshot=snapshot, active=active.to_dict(), rows=rows,
        policy=dict(domain_cap=1, family_count=3, budget=120),
        profile=profile, case_id=f"topology_{profile}_{seed}",
        optimizer_seed=_seed(profile, seed, "optimizer"), model=deepcopy(_MODEL),
        reference_state_count=1024, scope=SCOPE)


def _inputs(case, members, leader):
    try:
        active = Configuration.from_dict(case["active"])
        rows, snapshot, model, policy = case["rows"], case["snapshot"], case["model"], case["policy"]
        if (len(active.members) != 4 or type(rows) is not list
                or type(snapshot) is not dict or type(model) is not dict
                or model.get("schema") != SCHEMA or snapshot.get("nodes") != rows
                or model.get("quorum_rounds") != _MODEL["quorum_rounds"]
                or type(policy) is not dict or type(policy.get("domain_cap")) is not int
                or policy["domain_cap"] < 1):
            raise ProtocolRejected("invalid topology model context")
        public = {}
        for row in rows:
            node = row["node"]
            if (type(row) is not dict or type(node) is not str or not node or node in public
                    or type(row.get("available")) is not bool
                    or type(row.get("domain")) not in (str, int)):
                raise ProtocolRejected("invalid public topology node")
            _number(row.get("rtt_ms"), "client RTT")
            if _number(row.get("failure_rate"), "failure rate") > 1:
                raise ProtocolRejected("invalid topology failure probability")
            public[node] = row
        if (type(members) not in (list, tuple) or len(members) != 4
                or any(type(node) is not str for node in members)
                or tuple(members) != tuple(sorted(set(members))) or leader not in members
                or any(node not in public or not public[node]["available"] for node in members)
                or max(Counter(public[n]["domain"] for n in members).values()) > policy["domain_cap"]):
            raise ProtocolRejected("infeasible topology committee or leader")
        matrix = snapshot["latency_ms"]
        if type(matrix) is not dict or set(matrix) != set(public):
            raise ProtocolRejected("invalid complete topology delay matrix")
        for source, links in matrix.items():
            if type(links) is not dict or set(links) != set(public):
                raise ProtocolRejected("incomplete topology delay row")
            for target, value in links.items():
                delay = _number(value, "one-way delay")
                if (source == target and delay != 0.) or (source != target and delay == 0.):
                    raise ProtocolRejected("invalid topology self/peer delay")
        parameters = {name: _number(model[name], name, positive=name in
            ("attempt_timeout_ms", "success_floor")) for name in
            ("attempt_timeout_ms", "success_floor", "handover_base_ms", "replacement_ms", "leader_change_ms")}
        if parameters["success_floor"] > 1:
            raise ProtocolRejected("invalid topology success floor")
        if type(model["amortization_orders"]) is not int or model["amortization_orders"] < 1:
            raise ProtocolRejected("invalid topology amortization count")
        parameters["amortization_orders"] = model["amortization_orders"]
        return active, public, matrix, parameters
    except (KeyError, TypeError, ValueError, IndexError, AttributeError) as exc:
        if isinstance(exc, ProtocolRejected):
            raise
        raise ProtocolRejected("malformed topology objective input") from exc


def quorum_success_probability(failure_rates, leader_index, quorum):
    """Exact independent leader-up and nonleader Poisson-binomial success."""
    if (type(failure_rates) not in (list, tuple) or not failure_rates
            or type(leader_index) is not int or not 0 <= leader_index < len(failure_rates)
            or type(quorum) is not int or not 1 <= quorum <= len(failure_rates)):
        raise ProtocolRejected("invalid topology quorum probability arguments")
    failures = [_number(value, "failure rate") for value in failure_rates]
    if any(value > 1 for value in failures):
        raise ProtocolRejected("invalid topology failure probability")
    probabilities = [1.]
    for index, failure in enumerate(failures):
        if index == leader_index:
            continue
        next_values = [0.] * (len(probabilities) + 1)
        for successes, probability in enumerate(probabilities):
            next_values[successes] += probability * failure
            next_values[successes + 1] += probability * (1. - failure)
        probabilities = next_values
    return min(1., max(0., (1. - failures[leader_index]) * sum(probabilities[quorum - 1:])))


def _phase_times(matrix, alive, leader, quorum):
    # Called only for a successful, leader-up subset with at least q senders.
    def order(values):
        return sorted(values)[quorum - 1]
    proposal = {node: matrix[leader][node] for node in alive}
    prepare = {node: order(proposal[sender] + matrix[sender][node] for sender in alive)
               for node in alive}
    commit = {node: order(prepare[sender] + matrix[sender][node] for sender in alive)
              for node in alive}
    stable = {node: order(commit[sender] + matrix[sender][node] for sender in alive)
              for node in alive}
    return dict(proposal_arrival_ms=proposal, prepared_ms=prepare, committed_ms=commit,
        stable_order_ms=stable, quorum_visibility_ms=order(stable.values()))


def evaluate(case, members, leader):
    """Fresh scalar plus labeled components; never mutate or retain the case.

    Calling this for reporting is an additional model assessment, not an unpaid
    optimizer evaluation. Search callers should use ``score`` exactly once for
    every proposal and account separately for any component reconstruction.
    """
    active, rows, matrix, parameters = _inputs(case, members, leader)
    members = tuple(members)
    quorum = active.quorum
    failures = [rows[node]["failure_rate"] for node in members]
    probability = quorum_success_probability(failures, members.index(leader), quorum)
    others = tuple(node for node in members if node != leader)
    weighted_time = success_mass = 0.
    successful_subsets = positive_subsets = 0
    for mask in range(1 << len(others)):
        alive, weight = [leader], 1. - rows[leader]["failure_rate"]
        for index, node in enumerate(others):
            included = bool(mask & (1 << index))
            weight *= (1. - rows[node]["failure_rate"]) if included else rows[node]["failure_rate"]
            if included:
                alive.append(node)
        if not weight:
            continue
        positive_subsets += 1
        if len(alive) < quorum:
            continue
        timeline = _phase_times(matrix, alive, leader, quorum)
        weighted_time += weight * timeline["quorum_visibility_ms"]
        success_mass += weight
        successful_subsets += 1
    if not math.isclose(success_mass, probability, rel_tol=1e-12, abs_tol=1e-12):
        raise ProtocolRejected("topology success mixture disagrees with exact quorum probability")
    denominator = max(probability, parameters["success_floor"])
    retry = (weighted_time + (1. - probability) * parameters["attempt_timeout_ms"]) / denominator
    replacements = len(set(members) ^ set(active.members)) // 2
    leader_changed = leader != active.leader
    changed = bool(replacements or leader_changed)
    handover = ((parameters["handover_base_ms"] + parameters["replacement_ms"] * replacements
        + parameters["leader_change_ms"] * leader_changed) / parameters["amortization_orders"]
        if changed else 0.)
    result = dict(score_ms=retry + handover, retry_proxy_ms=retry,
        quorum_success_probability=probability, success_weighted_visibility_ms=weighted_time,
        conditional_success_visibility_ms=weighted_time / probability if probability else None,
        success_floor_applied=probability < parameters["success_floor"],
        amortized_handover_ms=handover, replacement_count=replacements,
        leader_changed=leader_changed, quorum=quorum,
        positive_leader_up_subsets=positive_subsets, successful_subsets=successful_subsets,
        all_up_timeline=_phase_times(matrix, members, leader, quorum), scope=SCOPE)
    if any(type(value) is float and not math.isfinite(value) for value in result.values()):
        raise ProtocolRejected("topology objective arithmetic overflow")
    return result


def score(case, members, leader):
    """One fresh, finite objective call for the declared committee/leader."""
    return float(evaluate(case, members, leader)["score_ms"])
