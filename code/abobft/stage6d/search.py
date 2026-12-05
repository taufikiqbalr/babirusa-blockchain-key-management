"""Paid local-first Babirusa search with complementary family donation.

The biological actions describe search operators, not consensus safety rules.
The optimizer remains a passive proposer and never changes a configuration.
An initial feasible descent protects the inexpensive local-search prefix.
Cooperation then exchanges two coupled coordinates between *paid* family
centres; candidate ordering uses geometry and public telemetry, never a free
objective probe.  No objective result is cached or reused for a new proposal.
"""
from __future__ import annotations

from collections import Counter
from itertools import combinations
import math
import random
from time import perf_counter, process_time

from ..common import Configuration, ProtocolRejected, canonical
from ..stage5c import search as previous


METHODS = ("retain", "greedy", "local", "babirusa", "no_donation",
    "random_donation", "ga", "babirusa_v1", "multi_start_local")
NEW_METHODS = ("babirusa", "no_donation", "random_donation", "multi_start_local")
feasible = previous.feasible
neighbors = previous.neighbors
_choice, _score, _rank = previous._choice, previous._score, previous._rank


def cooperative_candidates(recipient, donor, rows, cap):
    """Unscored, feasible two-coordinate donations from one paid family.

    A proposal imports one or two donor-exclusive members.  One-member
    proposals must also adopt a distinct donor leader, so ordinary one-change
    descent cannot generate the same move in one step.  Full donor endpoints
    are excluded structurally; every accepted proposal is assessed afresh.
    """
    members, leader = recipient
    donor_members, donor_leader = donor
    incoming = sorted(set(donor_members)-set(members))
    outgoing = sorted(set(members)-set(donor_members))
    proposals = set()
    for amount in (1, 2):
        for imported in combinations(incoming, amount):
            for removed in combinations(outgoing, amount):
                changed = tuple(sorted((set(members)-set(removed)) | set(imported)))
                for new_leader in dict.fromkeys((leader, donor_leader)):
                    candidate = changed, new_leader
                    coordinate_changes = amount + (new_leader != leader)
                    if (coordinate_changes >= 2 and candidate not in (recipient, donor)
                            and feasible(*candidate, rows, len(members), cap)):
                        proposals.add(candidate)
    return sorted(proposals, key=lambda x: (
        sum(_rank(n, rows)[0] for n in x[0]) + .5*_rank(x[1], rows)[0], x))


def _donor_order(recipient, others):
    """Prefer complementary paid geometry; objective score breaks ties only."""
    own = set(recipient["members"])
    return sorted(others, key=lambda row: (
        -(len(set(row["members"])-own) + (row["leader"] != recipient["leader"])),
        _score(row), row["call_id"]))


def optimize(objective, rows, active, *, budget, seed, method="babirusa", domain_cap=1,
        family_count=3, cpu_limit_ms=None):
    """Minimize a caller-supplied scalar, with every objective call paid.

    Old controls delegate to the unchanged Stage 5c implementation.  The new
    three arms have identical paid setup, initial descent and outer schedule.
    Their cooperation action alone differs: complementary donation, ordinary
    recombination, or recipient-only feasible refinement.  Whole-run ablations
    can subsequently evolve different centres and are not matched-parent
    causal trials.  CPU limits are cooperative checks before objective calls.
    """
    if method not in METHODS:
        raise ProtocolRejected("unknown Stage 6d search method")
    if method not in NEW_METHODS:
        mapped = "babirusa" if method == "babirusa_v1" else method
        result = previous.optimize(objective, rows, active, budget=budget, seed=seed,
            method=mapped, domain_cap=domain_cap, family_count=family_count,
            cpu_limit_ms=cpu_limit_ms)
        result["method"], result["source_method"] = method, mapped
        result["search_implementation"] = "unchanged_stage5c_control"
        return result
    cpu_start, wall_start = process_time(), perf_counter()
    if not callable(objective) or not isinstance(active, Configuration):
        raise ProtocolRejected("callable objective and active Configuration required")
    if type(seed) is not int:
        raise ProtocolRejected("integer search seed required")
    for name, value, maximum in (("budget", budget, 1000000),
            ("domain_cap", domain_cap, 1000000), ("family_count", family_count, 1000)):
        if type(value) is not int or not 1 <= value <= maximum:
            raise ProtocolRejected("invalid positive integer " + name)
    if cpu_limit_ms is not None and (type(cpu_limit_ms) not in (int, float)
            or not math.isfinite(cpu_limit_ms) or cpu_limit_ms <= 0):
        raise ProtocolRejected("invalid CPU limit")
    rows = previous._rows(rows)
    size, original, rng = len(active.members), (active.members, active.leader), random.Random(seed)
    ranked = sorted((n for n in rows if rows[n]["available"]), key=lambda n: _rank(n, rows))
    warm = original if feasible(*original, rows, size, domain_cap) else previous._draw(
        rows, size, domain_cap, rng, ranked)
    paid, counts, first_calls, centers = [], Counter(), {}, {}
    objective_cpu_ms, best, cpu_boundary_stop = 0.0, None, False
    honing_cursors, cooperation_cursors = {}, {}

    def remaining():
        nonlocal cpu_boundary_stop
        if len(paid) >= budget:
            return False
        if cpu_limit_ms is not None and 1000*(process_time()-cpu_start) >= cpu_limit_ms:
            cpu_boundary_stop = True
            return False
        return True

    def evaluate(candidate, operator, parents=(), family=None, donor_family=None, **extra):
        nonlocal objective_cpu_ms, best
        if not remaining():
            return None
        if not feasible(*candidate, rows, size, domain_cap):
            raise ProtocolRejected("internal infeasible objective proposal")
        if any(type(p) is not int or not 0 <= p < len(paid) for p in parents):
            raise ProtocolRejected("objective ancestry must reference earlier paid calls")
        if donor_family is not None and (len(parents) != 2 or family == donor_family
                or paid[parents[0]]["family_id"] != family
                or paid[parents[1]]["family_id"] != donor_family):
            raise ProtocolRejected("donation ancestry must match distinct paid families")
        stamp, error = process_time(), None
        try:
            value = objective(*candidate)
            if type(value) not in (int, float) or not math.isfinite(value):
                raise ValueError("objective did not return a finite scalar")
            value = float(value)
        except Exception as exc:
            value, error = None, type(exc).__name__ + ": " + str(exc)[:256]
        elapsed = 1000*(process_time()-stamp)
        objective_cpu_ms += elapsed
        members, leader = candidate
        imported = sorted((set(members) & set(paid[parents[1]]["members"]))
            - set(paid[parents[0]]["members"])) if donor_family is not None else []
        imported_leader = (donor_family is not None and leader == paid[parents[1]]["leader"]
            and leader != paid[parents[0]]["leader"])
        row = dict(call_id=len(paid), operator=operator, members=list(members), leader=leader,
            score=value, score_ms=value, objective_ok=error is None, objective_error=error,
            parent_call_ids=list(parents), family_id=family, donor_family_id=donor_family,
            donated_nodes=imported, donated_leader=imported_leader,
            duplicate_of_call_id=first_calls.get(candidate), objective_cpu_ms=elapsed,
            family_center_before_call_id=centers.get(family), family_center_replaced=False,
            family_update_reason=None, **extra)
        paid.append(row)
        first_calls.setdefault(candidate, row["call_id"])
        counts[operator] += 1
        if error is None and (best is None or value < best["score"]):
            best = row
        return row

    def update(row, family, *, force=False, reason="strict_objective_improvement"):
        if row is not None and (family not in centers or force
                or _score(row) < _score(paid[centers[family]])):
            centers[family] = row["call_id"]
            row["family_center_replaced"] = True
            row["family_update_reason"] = reason

    def honing(family, limit, operator="directed_honing"):
        parent = paid[centers[family]]
        options = neighbors(_choice(parent), rows, domain_cap)
        offset = honing_cursors.get(parent["call_id"], 0)
        for index in range(offset, min(len(options), offset+limit)):
            row = evaluate(options[index], operator, (parent["call_id"],), family,
                neighbor_index=index, neighborhood_size=len(options),
                selection_rule="ordered_first_improvement", parent_score=parent["score"])
            if row is None:
                return False
            honing_cursors[parent["call_id"]] = index+1
            if _score(row) < _score(parent):
                update(row, family)
                return True
        return False

    if warm is not None:
        row = evaluate(warm, "incumbent" if warm == original else "feasible_repair", family=0)
        update(row, 0, reason="paid_initialization")
    if warm is not None and remaining():
        greedy = previous._draw(rows, size, domain_cap, rng, ranked)
        for leader in sorted(greedy[0], key=lambda n: _rank(n, rows)):
            row = evaluate((greedy[0], leader), "shared_greedy_setup", (0,) if paid else (), family=0)
            update(row, 0)
            if not remaining():
                break
    # Exactly the unchanged local control's paid prefix, before family overhead.
    if centers:
        while remaining():
            if not honing(0, len(neighbors(_choice(paid[centers[0]]), rows, domain_cap)),
                    "local_first_improvement"):
                break
        # A strong generic alternative spends the same full ceiling on complete
        # first-improvement descents from independent restarts, without donors.
        if method == "multi_start_local":
            while remaining():
                row = evaluate(previous._draw(rows, size, domain_cap, rng),
                    "independent_scout", (), 0, restart=True, variation_uses_donor=False)
                update(row, 0, force=True, reason="paid_explorer_reseed")
                while remaining():
                    if not honing(0, len(neighbors(_choice(paid[centers[0]]), rows, domain_cap)),
                            "local_first_improvement"):
                        break
        for family in range(1, min(family_count, budget)):
            if not remaining():
                break
            candidate = previous._draw(rows, size, domain_cap, rng)
            for _ in range(8):
                if candidate not in {_choice(paid[i]) for i in centers.values()}:
                    break
                candidate = previous._draw(rows, size, domain_cap, rng)
            row = evaluate(candidate, "family_seed", family=family)
            update(row, family, reason="paid_initialization")
        round_id, stagnant_rounds = 0, 0
        while remaining():
            old_best = math.inf if best is None else best["score"]
            for family in sorted(centers):
                if not remaining():
                    break
                improved = honing(family, max(2, size))
                if improved or not remaining():
                    continue
                recipient = paid[centers[family]]
                others = _donor_order(recipient, [paid[i] for f, i in centers.items() if f != family])
                if method == "no_donation" or not others:
                    honing(family, 2, "recipient_only_control")
                    continue
                if method == "random_donation":
                    donor = others[0]
                    mixed = sorted(set(recipient["members"]) | set(donor["members"]))
                    rng.shuffle(mixed)
                    candidate = previous._draw(rows, size, domain_cap, rng, mixed)
                    row = evaluate(candidate, "ordinary_family_recombination",
                        (recipient["call_id"], donor["call_id"]), family, donor["family_id"],
                        round_id=round_id, variation_uses_donor=True)
                    update(row, family)
                else:
                    for donor in others:
                        key = recipient["call_id"], donor["call_id"]
                        options = cooperative_candidates(_choice(recipient), _choice(donor), rows, domain_cap)
                        index = cooperation_cursors.get(key, 0)
                        if index >= len(options):
                            continue
                        row = evaluate(options[index], "complementary_family_donation", key,
                            family, donor["family_id"], proposal_index=index,
                            proposal_count=len(options), round_id=round_id,
                            selection_rule="structural_complementarity_then_public_rank",
                            variation_uses_donor=True)
                        if row is not None:
                            cooperation_cursors[key] = index+1
                            update(row, family)
                        break
            if not remaining():
                break
            family = max(centers, key=lambda f: (_score(paid[centers[f]]), f))
            parent = paid[centers[family]]
            candidate = previous._draw(rows, size, domain_cap, rng)
            op = "independent_scout"
            if stagnant_rounds >= 3:
                op = "swim_relocation"
                for _ in range(7):
                    other = previous._draw(rows, size, domain_cap, rng)
                    if len(set(other[0])-set(parent["members"])) > len(set(candidate[0])-set(parent["members"])):
                        candidate = other
            row = evaluate(candidate, op, (), family, round_id=round_id,
                structural_distance=len(set(candidate[0])-set(parent["members"])),
                variation_uses_donor=False)
            update(row, family, force=True, reason="paid_explorer_reseed")
            now_best = math.inf if best is None else best["score"]
            stagnant_rounds = stagnant_rounds+1 if now_best >= old_best else 0
            round_id += 1
    selected = None if best is None else dict(members=list(best["members"]), leader=best["leader"],
        score=best["score"], call_id=best["call_id"])
    changed = best is not None and _choice(best) != original
    proposal = (Configuration(active.chain, active.epoch+1, tuple(best["members"]), best["leader"], active.digest)
        .to_dict()) if changed else None
    result = dict(method=method, seed=seed, budget=budget, cpu_limit_ms=cpu_limit_ms,
        candidate=proposal, changed=changed, selected=selected,
        members=None if best is None else list(best["members"]), leader=None if best is None else best["leader"],
        selected_score=None if best is None else best["score"], selected_call_id=None if best is None else best["call_id"],
        evaluations=len(paid), evaluation_log=paid, operator_counts=dict(counts),
        duplicates=sum(r["duplicate_of_call_id"] is not None for r in paid),
        failed_objective_calls=sum(not r["objective_ok"] for r in paid),
        family_centers={str(f):i for f,i in centers.items()}, objective_cpu_ms=objective_cpu_ms,
        cpu_ms=0.0, wall_ms=0.0, cpu_boundary_stop=cpu_boundary_stop, cpu_overshoot_ms=0.0,
        objective_accounting="every objective call, including setup, repeats and failures, is paid",
        score_convention="caller-supplied scalar; no biological bonus, final rescore or fitness memoization",
        installed=False, reason="no_feasible_available_committee" if warm is None else
            "no_successful_paid_objective" if best is None else "selected_best_paid",
        search_implementation="stage6d_multistart_local_control" if method == "multi_start_local"
            else "stage6d_local_first_complementary_cooperation",
        cpu_measurement_scope="process CPU through trace/result canonicalization; final timer stamps excluded")
    canonical(result)
    result["cpu_ms"] = 1000*(process_time()-cpu_start)
    result["wall_ms"] = 1000*(perf_counter()-wall_start)
    result["cpu_overshoot_ms"] = max(0.0, result["cpu_ms"]-cpu_limit_ms) if cpu_limit_ms is not None else 0.0
    return result


def audit_trace(result, rows, active, *, domain_cap=1):
    """Replay common accounting and exact complementary proposal ancestry.

    Objective recomputation is intentionally external; no audit time belongs to
    the optimizer's measured CPU.  This validates saved structure, not telemetry
    authenticity, biological claims or agreement safety.
    """
    native = dict(result)
    if result["method"] == "babirusa_v1":
        native["method"] = "babirusa"
    audit = previous.audit_trace(native, rows, active, domain_cap=domain_cap)
    public = previous._rows(rows)
    cursors, centres = {}, {}
    trace = result["evaluation_log"]
    for row in trace:
        if result["method"] in NEW_METHODS:
            allowed = {"incumbent", "feasible_repair", "shared_greedy_setup",
                "local_first_improvement", "family_seed", "directed_honing",
                "recipient_only_control", "ordinary_family_recombination",
                "complementary_family_donation", "independent_scout", "swim_relocation"}
            if row["operator"] not in allowed:
                raise ProtocolRejected("unknown Stage 6d operator")
            if row["donor_family_id"] is not None:
                if result["method"] in ("no_donation", "multi_start_local"):
                    raise ProtocolRejected("recipient-only control used a donor")
                expected = "ordinary_family_recombination" if result["method"] == "random_donation" else "complementary_family_donation"
                if row["operator"] != expected or row.get("variation_uses_donor") is not True:
                    raise ProtocolRejected("donation action disagrees with its declared control")
                parents = row["parent_call_ids"]
                if (parents[0] != centres.get(row["family_id"])
                        or parents[1] != centres.get(row["donor_family_id"])):
                    raise ProtocolRejected("cooperation used an obsolete paid centre")
            elif row["operator"] in ("ordinary_family_recombination", "complementary_family_donation"):
                raise ProtocolRejected("cooperation omitted its paid donor")
        if row["operator"] == "complementary_family_donation":
            if result["method"] != "babirusa":
                raise ProtocolRejected("complementary donation in a control arm")
            parents = row["parent_call_ids"]
            if len(parents) != 2 or parents[0] != centres.get(row["family_id"]):
                raise ProtocolRejected("donation must use its current paid family centre")
            donor = trace[parents[1]]
            if parents[1] != centres.get(row["donor_family_id"]):
                raise ProtocolRejected("donor must be its current paid family centre")
            options = cooperative_candidates(_choice(trace[parents[0]]), _choice(donor), public, domain_cap)
            key = tuple(parents)
            index = row["proposal_index"]
            if (type(index) is not int or index != cursors.get(key, 0)
                    or row["proposal_count"] != len(options) or not 0 <= index < len(options)
                    or row.get("selection_rule") != "structural_complementarity_then_public_rank"
                    or _choice(row) != options[index]):
                raise ProtocolRejected("donation skipped or changed an unpaid structural proposal")
            others = _donor_order(trace[parents[0]], [trace[i] for f, i in centres.items()
                if f != row["family_id"]])
            available = [d for d in others if cursors.get((parents[0], d["call_id"]), 0)
                < len(cooperative_candidates(_choice(trace[parents[0]]), _choice(d), public, domain_cap))]
            if not available or available[0]["call_id"] != parents[1]:
                raise ProtocolRejected("donation changed the structural donor order")
            cursors[key] = index+1
        if row["family_center_replaced"]:
            centres[row["family_id"]] = row["call_id"]
    return dict(audit, complementary_donation_calls=counts(trace, "complementary_family_donation"),
        implementation=result.get("search_implementation"))


def counts(trace, operator):
    return sum(row["operator"] == operator for row in trace)
