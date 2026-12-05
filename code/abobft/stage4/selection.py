"""Paid, representation-matched selection on observed public telemetry.

The forecast is an explicitly declared PBFT-inspired engineering model, not a
measurement or a fault detector. It includes the prototype's stable ORDER
exchange, local export/receipt work, a parent-link forecast, and original-record
deadline loss. No result can authorize a transition or change quorum rules.

Babirusa uses independently drawn scouts, distinct family centres, paid donation
offspring, one-change tusk refinement, stagnation-triggered relocation, and
improvement-credit scheduling. These are implemented mechanisms; their names do
not establish algorithmic novelty or performance superiority.
"""
from __future__ import annotations

from collections import Counter
import math
import random
from time import perf_counter, process_time

from ..common import Configuration, ProtocolRejected, canonical


DEFAULT_POLICY = dict(
    budget=40, domain_cap=1, horizon_ms=5000.0, deadline_ms=1000.0,
    block_operations=16, checkpoint_batch=16, stable_order_round_trips=3.0,
    timeout_ms=500.0, fixed_processing_ms=0.25, state_byte_ms=0.000002,
    message_ms=0.015, parent_forward_factor=0.5,
    unavailable_penalty_ms=20000.0, switch_base_ms=1.0,
    replacement_ms=2.0, state_transfer_byte_ms=0.000003,
    deadline_weight=1.0, family_count=3, idle_probe_orders=1,
    enable_scouts=True, enable_family=True, enable_tusk=True,
    enable_relocation=True, adaptive_schedule=True,
)


def _number(value, name, *, minimum=0.0, maximum=None):
    try:
        finite = type(value) in (int, float) and math.isfinite(value)
    except OverflowError:
        finite = False
    if (not finite or value < minimum or maximum is not None and value > maximum):
        raise ProtocolRejected(f"invalid finite {name}")
    return float(value)


def _integer(value, name, *, minimum=0, maximum=None):
    if type(value) is not int or value < minimum or maximum is not None and value > maximum:
        raise ProtocolRejected(f"invalid integer {name}")
    return value


def _inputs(snapshot, active, policy):
    if not isinstance(active, Configuration) or not isinstance(snapshot, dict) or not isinstance(policy, dict):
        raise ProtocolRejected("selection requires configuration and JSON objects")
    canonical(snapshot)
    canonical(policy)
    p = dict(DEFAULT_POLICY, **policy)
    for name in ("budget", "domain_cap", "block_operations", "checkpoint_batch", "family_count"):
        _integer(p[name], name, minimum=1, maximum=100000 if name == "budget" else 10000)
    _integer(p["idle_probe_orders"], "idle_probe_orders", minimum=0, maximum=10000)
    for name in ("enable_scouts", "enable_family", "enable_tusk", "enable_relocation", "adaptive_schedule"):
        if type(p[name]) is not bool:
            raise ProtocolRejected(f"{name} must be boolean")
    for name in DEFAULT_POLICY.keys() - {"budget", "domain_cap", "block_operations", "checkpoint_batch", "family_count", "idle_probe_orders",
            "enable_scouts", "enable_family", "enable_tusk", "enable_relocation", "adaptive_schedule"}:
        _number(p[name], name, minimum=0.000001 if name in ("horizon_ms", "deadline_ms") else 0)
    if snapshot.get("chain") != active.chain or not isinstance(snapshot.get("nodes"), list):
        raise ProtocolRejected("snapshot chain/nodes mismatch")
    _number(snapshot.get("observed_at_ms"), "observed_at_ms")
    for name in ("pending_originals", "offered_operations", "state_bytes"):
        _integer(snapshot.get(name), name, maximum=2**63-1)
    if "pending_ages_ms" in snapshot:
        ages = snapshot["pending_ages_ms"]
        if not isinstance(ages, list) or len(ages) != snapshot["pending_originals"]:
            raise ProtocolRejected("pending_ages_ms must contain one age per outstanding original")
        for age in ages:
            _number(age, "pending original age")
    if "pending_originals_known" in snapshot and type(snapshot["pending_originals_known"]) is not bool:
        raise ProtocolRejected("pending_originals_known must be boolean")
    _number(snapshot.get("oldest_age_ms"), "oldest_age_ms")
    parent = snapshot.get("parent")
    if not isinstance(parent, dict) or type(parent.get("available")) is not bool:
        raise ProtocolRejected("parent availability is required")
    if "chain" in parent and parent["chain"] is not None and (not isinstance(parent["chain"], str) or not parent["chain"]):
        raise ProtocolRejected("parent chain must be a nonempty identity or null")
    _number(parent.get("rtt_ms"), "parent.rtt_ms")
    _integer(parent.get("pending_originals"), "parent.pending_originals", maximum=2**63-1)
    rows = {}
    for row in snapshot["nodes"]:
        if not isinstance(row, dict) or not isinstance(row.get("node"), str) or not row["node"]:
            raise ProtocolRejected("node telemetry requires an identity")
        if row["node"] in rows or type(row.get("available")) is not bool:
            raise ProtocolRejected("node telemetry must be unique with boolean availability")
        domain = row.get("domain")
        if type(domain) not in (str, int) or domain == "":
            raise ProtocolRejected("node domain must be a string or integer")
        _number(row.get("rtt_ms"), "node.rtt_ms")
        _number(row.get("failure_rate"), "node.failure_rate", maximum=1)
        rows[row["node"]] = dict(row)
    return rows, p


def _feasible(members, leader, rows, size, cap):
    return (len(members) == size and tuple(sorted(set(members))) == tuple(members)
            and leader in members and all(node in rows and rows[node]["available"] for node in members)
            and max(Counter(rows[node]["domain"] for node in members).values(), default=0) <= cap)


def _probability_at_least(probabilities, count):
    distribution = [1.0]
    for probability in probabilities:
        updated = [0.0] * (len(distribution) + 1)
        for i, mass in enumerate(distribution):
            updated[i] += mass * (1.0 - probability)
            updated[i+1] += mass * probability
        distribution = updated
    return sum(distribution[max(0, count):])


def _deadline_fraction(snapshot, visibility_ms, policy):
    """Average per-original deadline loss under common batch-completion time.

    Each observed original has unit weight regardless of checkpoint grouping.
    Legacy fixtures lacking individual ages explicitly use the oldest age as
    an assumption for every outstanding original; no repeated list is built.
    """
    if not snapshot["pending_originals"]:
        return 0.0, "no_observed_outstanding_originals"

    def fraction(age):
        return min(1.0, max(0.0,
            (age+visibility_ms-policy["deadline_ms"])/policy["horizon_ms"]))

    if "pending_ages_ms" in snapshot:
        ages = snapshot["pending_ages_ms"]
        return math.fsum(fraction(age) for age in ages)/len(ages), "one_observed_age_per_original_common_batch_completion"
    return fraction(snapshot["oldest_age_ms"]), "legacy_oldest_age_repeated_for_all_originals"


def forecast(snapshot, active, members, leader, policy, switching=False, search_cpu_ms=0):
    """Return a finite millisecond cost forecast and all accounting components.

    Retention may contain a missing/unavailable member and receives a finite
    penalty. Search calls must independently establish proposal feasibility.
    Failure rates are observed rates in an independence approximation, never
    Byzantine identities or certified failure probabilities.
    """
    rows, p = _inputs(snapshot, active, policy)
    if (not isinstance(members, (tuple, list)) or len(members) != len(active.members)
            or any(not isinstance(node, str) or not node for node in members)
            or tuple(sorted(set(members))) != tuple(members) or leader not in members
            or type(switching) is not bool):
        raise ProtocolRejected("invalid forecast committee")
    cpu = _number(search_cpu_ms, "search_cpu_ms")
    n, q = len(members), active.quorum
    missing = sum(node not in rows or not rows[node]["available"] for node in members)
    fallback = p["unavailable_penalty_ms"]
    rtt = {node: rows[node]["rtt_ms"] if node in rows and rows[node]["available"] else fallback for node in members}
    success = {node: 1.0-rows[node]["failure_rate"] if node in rows and rows[node]["available"] else 0.0 for node in members}
    probability = success[leader] * _probability_at_least([success[node] for node in members if node != leader], q-1)
    # A nonzero floor prevents infinite/NaN records; it is a declared modelling
    # cap, not a claim that an unavailable quorum can actually make progress.
    safe_probability = max(0.01, probability)
    quorum_rtt = sorted(rtt.values())[q-1]
    processing = p["fixed_processing_ms"] + snapshot["state_bytes"]*p["state_byte_ms"]
    message = p["message_ms"] * (2*n*(n-1) + 3*(n-1))
    attempt = p["stable_order_round_trips"]*quorum_rtt + 0.5*rtt[leader] + processing + message
    local = (attempt + p["timeout_ms"]*(1.0-probability))/safe_probability + missing*fallback
    parent = snapshot["parent"]
    # An explicit null parent identifies the root chain. Missing ``chain`` is
    # accepted for the original single-edge public fixture, not inferred to
    # create a fictitious root-to-parent link.
    has_parent = not ("chain" in parent and parent["chain"] is None)
    parent_ms = 0.0
    if has_parent:
        parent_ms = parent["rtt_ms"] + p["parent_forward_factor"]*rtt[leader]
        parent_ms += (parent["pending_originals"]/p["checkpoint_batch"])*parent["rtt_ms"]
        if not parent["available"]:
            parent_ms += p["horizon_ms"] + fallback
    # offered_operations is cumulative observed finalized history in the
    # monitor. It is NOT future offered load, and pending originals are a
    # subset. Only outstanding originals enter this finite-horizon workload.
    work = snapshot["pending_originals"]
    blocks = math.ceil(work/p["block_operations"]) if work else 0
    exports = math.ceil(work/p["checkpoint_batch"]) if work and has_parent else 0
    # Queue-export and finalized receipt each consume one genuine local ORDER.
    local_work = blocks + 2*exports
    # With no observed outstanding work, assess a declared reference number of
    # local orders. This is a capacity probe, never observed or future demand.
    # In particular the root chain retains its real BFT-order cost rather than
    # being ranked by a nonexistent upstream link.
    reference_capacity_orders = p["idle_probe_orders"] if not local_work else 0
    total_assessed_orders = local_work + reference_capacity_orders
    replacements = len(set(members) - set(active.members))
    switching_ms = (p["switch_base_ms"] + replacements*p["replacement_ms"]
                    + snapshot["state_bytes"]*p["state_transfer_byte_ms"]) if switching else 0.0
    visibility = total_assessed_orders*local + parent_ms + switching_ms + cpu
    horizon = p["horizon_ms"]
    predicted_late_fraction, deadline_age_scope = _deadline_fraction(snapshot, visibility, p)
    deadline_loss = p["deadline_weight"]*horizon*predicted_late_fraction
    # This is the mean completion time under the explicitly assumed common
    # cumulative-batch completion time. Original count already contributes to
    # the number of demanded local orders; it is not counted again here.
    weighted_visibility = visibility
    score = weighted_visibility + deadline_loss
    values = dict(score_ms=score, local_order_ms=local, attempt_ms=attempt,
        quorum_success_probability=probability, quorum_rtt_ms=quorum_rtt,
        processing_ms=processing, message_ms=message, parent_ms=parent_ms,
        visibility_ms=visibility, weighted_visibility_ms=weighted_visibility,
        predicted_late_fraction=predicted_late_fraction, deadline_loss_ms=deadline_loss,
        deadline_age_scope=deadline_age_scope,
        observed_original_age_count=len(snapshot.get("pending_ages_ms", [])),
        switching_ms=switching_ms, search_cpu_ms=cpu, unavailable_members=missing,
        original_records=work, observed_cumulative_originals=snapshot["offered_operations"],
        local_work_orders=local_work, reference_capacity_orders=reference_capacity_orders,
        total_assessed_orders=total_assessed_orders, has_configured_parent=has_parent,
        outstanding_originals_known=snapshot.get("pending_originals_known", True),
        reference_capacity_reason=("zero_observed_backlog_capacity_reference"
            if snapshot.get("pending_originals_known", True) else "unknown_backlog_capacity_reference")
            if reference_capacity_orders else None,
        workload_scope="outstanding originals plus separately labelled idle reference capacity orders",
        configuration_size=n,
        stable_order_round_trips=p["stable_order_round_trips"],
        scope="telemetry_forecast_not_measured_service_or_byzantine_probability")
    if any(isinstance(v, float) and not math.isfinite(v) for v in values.values()):
        raise ProtocolRejected("forecast overflow")
    return values


def _ranked(rows):
    return sorted((node for node in rows if rows[node]["available"]),
        key=lambda node: (rows[node]["rtt_ms"] + 500.0*rows[node]["failure_rate"], node))


def _draw(rows, size, cap, rng, preferred=()):
    order = list(dict.fromkeys(preferred))
    rest = [node for node in rows if rows[node]["available"] and node not in order]
    rng.shuffle(rest)
    order.extend(rest)
    members, domains = [], Counter()
    for node in order:
        if node not in rows or not rows[node]["available"]:
            continue
        domain = rows[node]["domain"]
        if domains[domain] < cap:
            members.append(node)
            domains[domain] += 1
        if len(members) == size:
            selected = tuple(sorted(members))
            return selected, rng.choice(selected)
    raise ProtocolRejected("no eligible committee satisfies the domain capacity")


def _neighbors(choice, rows, cap):
    members, leader = choice
    for alternative in members:
        if alternative != leader:
            yield members, alternative
    outside = [node for node in sorted(rows) if rows[node]["available"] and node not in members]
    for old in members:
        for new in outside:
            candidate = tuple(sorted((set(members)-{old}) | {new}))
            new_leader = new if old == leader else leader
            if _feasible(candidate, new_leader, rows, len(members), cap):
                yield candidate, new_leader


def optimize(snapshot, active, policy, seed, method="babirusa"):
    """Run paid search; retain every duplicate call and its provenance.

    ``selected_score`` compares candidates with CPU set to zero for a common
    search objective. ``forecast.score_ms`` additionally charges the actual
    entire search CPU and is the value an invocation/switching gate must use.
    Cheap baselines finish naturally and are never padded to Babirusa's budget.
    """
    cpu_start, wall_start = process_time(), perf_counter()
    rows, p = _inputs(snapshot, active, policy)
    if type(seed) is not int or method not in ("babirusa", "greedy", "local", "retain"):
        raise ProtocolRejected("unknown method or noninteger seed")
    rng = random.Random(seed)
    size, cap, budget = len(active.members), p["domain_cap"], p["budget"]
    original = (active.members, active.leader)
    baseline = forecast(snapshot, active, *original, p)
    paid, counts = [], Counter()
    final_credits = {}
    objective_cpu = 0.0
    eligible = _feasible(*original, rows, size, cap)
    if method == "retain" and not eligible:
        return dict(candidate=None, changed=False, method=method, seed=seed,
            evaluations=0, evaluation_log=[], selected_score=baseline["score_ms"],
            baseline_score=baseline["score_ms"], retain_forecast=baseline, forecast=baseline,
            cpu_ms=1000*(process_time()-cpu_start), wall_ms=1000*(perf_counter()-wall_start),
            paid_objective_cpu_ms=0.0, operator_counts={},
            native_forecast_accounting=dict(paid_candidate_calls=0, retention_assessments=1, report_assessments=0, total_calls=1),
            reason="retention_is_ineligible_for_proposal")
    try:
        warm = original if eligible else _draw(rows, size, cap, rng, _ranked(rows))
    except ProtocolRejected:
        return dict(candidate=None, changed=False, method=method, seed=seed,
            evaluations=0, evaluation_log=[], selected_score=baseline["score_ms"],
            baseline_score=baseline["score_ms"], retain_forecast=baseline, forecast=baseline,
            cpu_ms=1000*(process_time()-cpu_start), wall_ms=1000*(perf_counter()-wall_start),
            paid_objective_cpu_ms=0.0, operator_counts={},
            native_forecast_accounting=dict(paid_candidate_calls=0, retention_assessments=1, report_assessments=0, total_calls=1),
            reason="no_feasible_available_committee")

    def evaluate(choice, operator, parents=(), family=None, donor_family=None):
        nonlocal objective_cpu
        if len(paid) >= budget:
            return None
        members, leader = choice
        if not _feasible(members, leader, rows, size, cap):
            raise ProtocolRejected("internal search generated an infeasible paid choice")
        if any(type(i) is not int or not 0 <= i < len(paid) for i in parents):
            raise ProtocolRejected("paid offspring must reference earlier paid parents")
        stamp = process_time()
        value = forecast(snapshot, active, members, leader, p, switching=(choice != original))
        objective_cpu += 1000*(process_time()-stamp)
        donated = []
        if operator == "family_donation":
            if len(parents) != 2 or parents[0] == parents[1] or family == donor_family:
                raise ProtocolRejected("donation needs different paid family parents")
            donated = sorted((set(members) & set(paid[parents[1]]["members"])) - set(paid[parents[0]]["members"]))
        row = dict(call_id=len(paid), operator=operator, members=list(members), leader=leader,
            score_ms=value["score_ms"], parent_call_ids=list(parents), family_id=family,
            donor_family_id=donor_family, donated_nodes=donated, forecast=value)
        paid.append(row)
        counts[operator] += 1
        return row

    def choice(row):
        return tuple(row["members"]), row["leader"]

    best = evaluate(warm, "incumbent", family=0)

    def adopt(row):
        nonlocal best
        if row is not None and row["score_ms"] < best["score_ms"]:
            best = row

    if method == "greedy" and len(paid) < budget:
        members, _ = _draw(rows, size, cap, rng, _ranked(rows))
        for leader in sorted(members, key=lambda node: (rows[node]["rtt_ms"], node)):
            adopt(evaluate((members, leader), "greedy_rank", (0,)))
            if len(paid) >= budget:
                break
    elif method == "local":
        while len(paid) < budget:
            before = best
            for neighbor in _neighbors(choice(before), rows, cap):
                adopt(evaluate(neighbor, "local_refinement", (before["call_id"],)))
                if len(paid) >= budget:
                    break
            if best is before:
                break
    elif method == "babirusa":
        families = [best]
        seen = {choice(best)}
        # Bounded attempts find distinct centres without silently evaluating
        # candidates. Only score-bearing calls consume the declared budget.
        for family in range(1, min(p["family_count"], budget)):
            candidate = _draw(rows, size, cap, rng)
            for _ in range(20):
                if candidate not in seen:
                    break
                candidate = _draw(rows, size, cap, rng)
            if candidate in seen:
                break
            seen.add(candidate)
            row = evaluate(candidate, "family_seed", family=family)
            families.append(row)
            adopt(row)
        credits = dict(scout=1.0, family_donation=1.0, tusk_refinement=1.0, island_hop=1.0)
        enabled = [name for name, flag in (("scout", "enable_scouts"), ("family_donation", "enable_family"),
                   ("tusk_refinement", "enable_tusk")) if p[flag] and (name != "family_donation" or len(families) > 1)]
        if not enabled and p["enable_relocation"]:
            enabled = ["island_hop"]
        stagnation, iteration = 0, 0
        while enabled and len(paid) < budget:
            if p["enable_relocation"] and stagnation >= max(4, len(families)):
                operator = "island_hop"
            elif iteration < len(enabled):
                operator = enabled[iteration]
            elif p["adaptive_schedule"]:
                operator = rng.choices(enabled, weights=[1+credits[name] for name in enabled])[0]
            else:
                operator = enabled[iteration % len(enabled)]
            family = iteration % len(families)
            parent = families[family]
            parents, donor_family = (parent["call_id"],), None
            if operator == "scout":
                candidate = _draw(rows, size, cap, rng)
                parents = ()  # An independent scout does not copy a best point.
            elif operator == "family_donation":
                donor_family = rng.choice([i for i in range(len(families)) if i != family])
                donor = families[donor_family]
                parents = (parent["call_id"], donor["call_id"])
                donor_exclusive = sorted(set(donor["members"])-set(parent["members"]))
                rng.shuffle(donor_exclusive)
                mixed = list(parent["members"])
                rng.shuffle(mixed)
                # Give an actual donor-exclusive gene priority when one exists.
                preferred = donor_exclusive[:1] + mixed[:max(0, size-1)] + donor["members"]
                members, leader = _draw(rows, size, cap, rng, preferred)
                if donor["leader"] in members and rng.random() < 0.5:
                    leader = donor["leader"]
                candidate = members, leader
            elif operator == "island_hop":
                candidate = _draw(rows, size, cap, rng)
                for _ in range(20):
                    if len(set(candidate[0])-set(parent["members"])) >= max(1, size//2):
                        break
                    candidate = _draw(rows, size, cap, rng)
                stagnation = 0
            else:
                neighbors = list(_neighbors(choice(parent), rows, cap))
                candidate = rng.choice(neighbors) if neighbors else choice(parent)
            row = evaluate(candidate, operator, parents, family, donor_family)
            prior_best = best["score_ms"]
            improvement = max(0.0, parent["score_ms"]-row["score_ms"])/max(1.0, abs(parent["score_ms"]))
            row["family_center_call_id"] = parent["call_id"]
            row["operator_credit_before"] = credits[operator]
            credits[operator] = 0.8*credits[operator] + improvement
            row["operator_credit_after"] = credits[operator]
            row["normalized_parent_improvement"] = improvement
            row["adaptive_schedule"] = p["adaptive_schedule"]
            row["family_center_replaced"] = row["score_ms"] < parent["score_ms"] or operator == "island_hop"
            if row["family_center_replaced"]:
                families[family] = row
            adopt(row)
            stagnation = 0 if best["score_ms"] < prior_best else stagnation+1
            iteration += 1
        final_credits = dict(credits)

    members, leader = choice(best)
    changed = (members, leader) != original
    complete = forecast(snapshot, active, members, leader, p, switching=changed)
    candidate = Configuration(active.chain, active.epoch+1, members, leader, active.digest)
    result = dict(candidate=candidate.to_dict(), changed=changed, method=method, seed=seed,
        evaluations=len(paid), evaluation_log=paid, selected_score=best["score_ms"],
        selected_call_id=best["call_id"], first_feasible_score=paid[0]["score_ms"],
        baseline_score=baseline["score_ms"], retain_forecast=baseline, forecast=complete,
        cpu_ms=0.0, wall_ms=0.0,
        paid_objective_cpu_ms=objective_cpu, operator_counts=dict(counts), budget=budget,
        native_forecast_accounting=dict(paid_candidate_calls=len(paid), retention_assessments=1,
            report_assessments=1, total_calls=len(paid)+2),
        operator_credits=final_credits,
        score_convention="paid scores exclude search CPU; final forecast charges measured invocation CPU",
        cpu_measurement_scope="process CPU through search, candidate construction, final forecast and initial result serialization; final accounting stamp excluded",
        telemetry_scope="observed_available_candidates_no_fault_oracle", installed=False)
    canonical(result)
    # Stamp after report construction/serialization. As with any in-function
    # timer, the stamp itself and returning to the caller are outside this
    # measurement; the controller can also record the full external call.
    cpu_ms = 1000*(process_time()-cpu_start)
    complete["search_cpu_ms"] = cpu_ms
    complete["visibility_ms"] += cpu_ms
    complete["weighted_visibility_ms"] = complete["visibility_ms"]
    complete["predicted_late_fraction"], complete["deadline_age_scope"] = _deadline_fraction(snapshot, complete["visibility_ms"], p)
    complete["deadline_loss_ms"] = p["deadline_weight"]*p["horizon_ms"]*complete["predicted_late_fraction"]
    complete["score_ms"] = complete["weighted_visibility_ms"] + complete["deadline_loss_ms"]
    result["cpu_ms"] = cpu_ms
    result["wall_ms"] = 1000*(perf_counter()-wall_start)
    return result
