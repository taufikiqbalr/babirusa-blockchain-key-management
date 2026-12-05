"""Direct feasible-set search with paid family relinking and directed honing.

This is a new development implementation, not a change to frozen Stage 4/5
algorithms.  The objective is supplied by the caller and is never amended by a
biological label.  Every call, repeat, non-finite return and raised exception is
retained in the paid trace.  Public telemetry only orders unscored proposals.
"""
from __future__ import annotations

from collections import Counter
import math
import random
from time import perf_counter, process_time

from ..common import Configuration, ProtocolRejected, canonical


METHODS = ("retain", "greedy", "local", "babirusa", "no_donation", "random_donation", "ga")


def _rows(value):
    items = list(value.values()) if isinstance(value, dict) else value
    if not isinstance(items, list):
        raise ProtocolRejected("rows must be a node mapping or list")
    result = {}
    for row in items:
        if not isinstance(row, dict) or not isinstance(row.get("node"), str) or not row["node"]:
            raise ProtocolRejected("public row requires a node identity")
        node, domain = row["node"], row.get("domain")
        if node in result or type(row.get("available")) is not bool or type(domain) not in (str, int):
            raise ProtocolRejected("public rows require unique nodes, domains and boolean availability")
        for name in ("rtt_ms", "failure_rate"):
            value = row.get(name, 0.0)
            if type(value) not in (float, int) or not math.isfinite(value) or value < 0:
                raise ProtocolRejected("invalid public ranking telemetry")
        if row.get("failure_rate", 0.0) > 1:
            raise ProtocolRejected("invalid public failure rate")
        result[node] = dict(row)
    return result


def feasible(members, leader, rows, size, domain_cap):
    """The shared representation and proposal constraint for every method."""
    return (tuple(members) == tuple(sorted(set(members))) and len(members) == size
        and leader in members and all(n in rows and rows[n]["available"] for n in members)
        and max(Counter(rows[n]["domain"] for n in members).values(), default=0) <= domain_cap)


def _rank(node, rows):
    row = rows[node]
    return row.get("rtt_ms", 0.0) + 500.0*row.get("failure_rate", 0.0), node


def _draw(rows, size, cap, rng, preferred=()):
    eligible = sorted(n for n in rows if rows[n]["available"])
    rng.shuffle(eligible)
    order = list(dict.fromkeys(list(preferred) + eligible))
    selected, counts = [], Counter()
    for node in order:
        if node not in rows or not rows[node]["available"]:
            continue
        domain = rows[node]["domain"]
        if counts[domain] < cap:
            counts[domain] += 1
            selected.append(node)
        if len(selected) == size:
            members = tuple(sorted(selected))
            return members, rng.choice(members)
    return None


def neighbors(choice, rows, cap):
    """All single replacements and leader changes, without objective probes.

    Sorting uses public latency/failure telemetry, with canonical identity ties.
    It is an ordering heuristic, not an assertion that the scalar objective is
    additive or that the earliest proposal is better.
    """
    members, leader = choice
    result = {(members, n) for n in members if n != leader}
    for old in members:
        for new in sorted(rows):
            if new in members or not rows[new]["available"]:
                continue
            changed = tuple(sorted((set(members)-{old}) | {new}))
            new_leader = new if old == leader else leader
            if feasible(changed, new_leader, rows, len(members), cap):
                result.add((changed, new_leader))
    return sorted(result, key=lambda x: (
        sum(_rank(n, rows)[0] for n in x[0]) + .5*_rank(x[1], rows)[0], x))


def _choice(row):
    return tuple(row["members"]), row["leader"]


def _score(row):
    return row["score"] if row["objective_ok"] else math.inf


def _transfer(recipient, donor, rows, cap, count):
    """Deterministic feasible donor-exclusive block exchange, no score probes.

    A full donor endpoint is avoided when a proper intermediate is available;
    no score is reused to score that intermediate.  Each transfer imports one
    actual donor-exclusive member.  Under a full domain it removes an existing
    member of that domain; otherwise it removes the least ranked non-donor.
    """
    original, leader = recipient
    donor_members, donor_leader = donor
    incoming = sorted(set(donor_members)-set(original), key=lambda n: _rank(n, rows))
    if not incoming:
        return (original, donor_leader) if donor_leader != leader else None
    amount = min(count, len(incoming))
    if amount == len(incoming) and len(incoming) > 1:
        amount -= 1
    selected = set(original)
    for node in incoming[:amount]:
        domain = rows[node]["domain"]
        full = sum(rows[n]["domain"] == domain for n in selected) >= cap
        removable = [n for n in selected if n not in donor_members
            and (not full or rows[n]["domain"] == domain)]
        if not removable:
            raise ProtocolRejected("feasible donor exchange could not preserve its domain cap")
        selected.remove(max(removable, key=lambda n: _rank(n, rows)))
        selected.add(node)
    members = tuple(sorted(selected))
    if leader not in members:
        leader = donor_leader if donor_leader in members else min(members, key=lambda n: _rank(n, rows))
    return members, leader


def optimize(objective, rows, active, *, budget, seed, method="babirusa", domain_cap=1,
        family_count=3, cpu_limit_ms=None):
    """Minimize ``objective(members_tuple, leader)`` on one frozen public state.

    All methods share a paid incumbent and deterministic greedy warm start.
    ``retain`` pays for the incumbent only.  ``greedy`` stops after that setup;
    ``local`` performs first-improvement feasible descent and stops at a local
    optimum.  Population methods consume the count ceiling unless a cooperative
    CPU limit stops them.  The CPU check precedes each objective call; overruns
    and a possibly empty prefix are reported, not claimed as strict CPU bounds.

    The caller alone decides whether to invoke this function and whether a
    selected proposal warrants an authorized BFT transition.  No keys, quorum
    rules, epochs or active configuration are mutated here.
    """
    cpu_start, wall_start = process_time(), perf_counter()
    if not callable(objective) or not isinstance(active, Configuration):
        raise ProtocolRejected("callable objective and active Configuration required")
    if type(seed) is not int or method not in METHODS:
        raise ProtocolRejected("invalid search method or seed")
    for name, value, maximum in (("budget", budget, 1000000), ("domain_cap", domain_cap, 1000000),
            ("family_count", family_count, 1000)):
        if type(value) is not int or not 1 <= value <= maximum:
            raise ProtocolRejected("invalid positive integer " + name)
    if cpu_limit_ms is not None and (type(cpu_limit_ms) not in (int, float)
            or not math.isfinite(cpu_limit_ms) or cpu_limit_ms <= 0):
        raise ProtocolRejected("invalid CPU limit")
    rows = _rows(rows)
    size, original, rng = len(active.members), (active.members, active.leader), random.Random(seed)
    ranked = sorted((n for n in rows if rows[n]["available"]), key=lambda n: _rank(n, rows))
    warm = original if feasible(*original, rows, size, domain_cap) else _draw(rows, size, domain_cap, rng, ranked)
    paid, counts, first_calls, centers = [], Counter(), {}, {}
    objective_cpu_ms, best, cpu_boundary_stop = 0.0, None, False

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
        duplicate = first_calls.get(candidate)
        row = dict(call_id=len(paid), operator=operator, members=list(members), leader=leader,
            score=value, score_ms=value, objective_ok=error is None, objective_error=error,
            parent_call_ids=list(parents), family_id=family, donor_family_id=donor_family,
            donated_nodes=imported, donated_leader=imported_leader, duplicate_of_call_id=duplicate,
            objective_cpu_ms=elapsed, family_center_before_call_id=centers.get(family),
            family_center_replaced=False, family_update_reason=None, **extra)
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

    def honing(family, limit, cursors, operator="directed_honing"):
        parent = paid[centers[family]]
        options = neighbors(_choice(parent), rows, domain_cap)
        offset = cursors.get(parent["call_id"], 0)
        for index in range(offset, min(len(options), offset+limit)):
            row = evaluate(options[index], operator, (parent["call_id"],), family,
                neighbor_index=index, neighborhood_size=len(options),
                selection_rule="ordered_first_improvement", parent_score=parent["score"])
            if row is None:
                return False
            cursors[parent["call_id"]] = index+1
            if _score(row) < _score(parent):
                update(row, family)
                return True
        return False

    if warm is not None and (method != "retain" or warm == original):
        row = evaluate(warm, "incumbent" if warm == original else "feasible_repair", family=0)
        update(row, 0, reason="paid_initialization")
    if method != "retain" and warm is not None and remaining():
        greedy = _draw(rows, size, domain_cap, rng, ranked)
        for leader in sorted(greedy[0], key=lambda n: _rank(n, rows)):
            row = evaluate((greedy[0], leader), "shared_greedy_setup", (0,) if paid else (), family=0)
            update(row, 0)
            if not remaining():
                break

    if method == "local" and centers:
        cursor = {}
        while remaining():
            if not honing(0, len(neighbors(_choice(paid[centers[0]]), rows, domain_cap)), cursor,
                    "local_first_improvement"):
                break

    elif method == "ga" and centers:
        population = [paid[centers[0]]]
        while len(population) < max(4, 2*family_count) and remaining():
            row = evaluate(_draw(rows, size, domain_cap, rng), "ga_population_seed")
            if row is not None:
                population.append(row)
        while remaining():
            first = min(rng.sample(population, min(2, len(population))), key=_score)
            second = min(rng.sample(population, min(2, len(population))), key=_score)
            union = sorted(set(first["members"]) | set(second["members"]))
            rng.shuffle(union)
            candidate = _draw(rows, size, domain_cap, rng, union)
            if rng.random() < .25:
                options = neighbors(candidate, rows, domain_cap)
                if options:
                    candidate = rng.choice(options)
            row = evaluate(candidate, "ga_recombine", (first["call_id"], second["call_id"]),
                mutation_probability=.25)
            if row is not None:
                worst = max(range(len(population)), key=lambda i: _score(population[i]))
                if _score(row) < _score(population[worst]):
                    population[worst] = row

    elif method in ("babirusa", "no_donation", "random_donation") and centers:
        for family in range(1, min(family_count, budget)):
            if not remaining():
                break
            candidate = _draw(rows, size, domain_cap, rng)
            # Diversity is structural only.  These draws never call objective.
            for _ in range(8):
                if candidate not in {_choice(paid[i]) for i in centers.values()}:
                    break
                candidate = _draw(rows, size, domain_cap, rng)
            row = evaluate(candidate, "family_seed", family=family)
            update(row, family, reason="paid_initialization")
        cursors, round_id, stagnant_rounds = {}, 0, 0
        while remaining():
            old_best = math.inf if best is None else best["score"]
            for family in sorted(centers):
                if not remaining():
                    break
                recipient = paid[centers[family]]
                others = [paid[i] for f, i in centers.items() if f != family]
                donor = min(others, key=lambda r: (_score(r), r["call_id"])) if others else None
                if donor is not None and method != "no_donation":
                    # A paid path may cross a worse point; only a strict gain
                    # replaces a centre.  Donor remains the earlier paid state.
                    path = recipient
                    for step in range(2):
                        if method == "random_donation":
                            mixed = sorted(set(path["members"]) | set(donor["members"]))
                            rng.shuffle(mixed)
                            candidate = _draw(rows, size, domain_cap, rng, mixed)
                            op = "ordinary_family_recombination"
                        else:
                            candidate = _transfer(_choice(path), _choice(donor), rows, domain_cap, 2)
                            op = "family_block_relink"
                        if candidate is None:
                            break
                        row = evaluate(candidate, op, (path["call_id"], donor["call_id"]), family,
                            donor["family_id"], path_origin_call_id=recipient["call_id"],
                            path_step=step, round_id=round_id, variation_uses_donor=True)
                        if row is None:
                            break
                        update(row, family)
                        path = row
                elif method == "no_donation":
                    honing(family, 2, cursors, "recipient_only_control")
                honing(family, max(2, size), cursors)
            if not remaining():
                break
            family = max(centers, key=lambda f: (_score(paid[centers[f]]), f))
            parent = paid[centers[family]]
            candidate = _draw(rows, size, domain_cap, rng)
            op = "independent_scout"
            if stagnant_rounds >= 3:
                op = "swim_relocation"
                for _ in range(7):
                    other = _draw(rows, size, domain_cap, rng)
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
        cpu_ms=0.0, wall_ms=0.0, cpu_boundary_stop=cpu_boundary_stop,
        cpu_overshoot_ms=0.0, objective_accounting="every objective call, including setup, repeats and failures, is paid",
        score_convention="caller-supplied scalar; no biological bonus, final rescore or fitness memoization",
        installed=False, reason="no_feasible_available_committee" if warm is None else
            "retention_ineligible" if method == "retain" and warm != original else
            "no_successful_paid_objective" if best is None else "selected_best_paid",
        cpu_measurement_scope="process CPU through trace/result canonicalization; final timer stamps excluded")
    canonical(result)
    result["cpu_ms"] = 1000*(process_time()-cpu_start)
    result["wall_ms"] = 1000*(perf_counter()-wall_start)
    result["cpu_overshoot_ms"] = max(0.0, result["cpu_ms"]-cpu_limit_ms) if cpu_limit_ms is not None else 0.0
    return result


def audit_trace(result, rows, active, *, domain_cap=1):
    """Replay structural paid ancestry, family updates and selected endpoint.

    This does not authenticate a supplied objective or timestamps.  Scientific
    evidence should separately recompute every saved scalar from its frozen
    public context and source-pinned objective.
    """
    rows = _rows(rows)
    trace, centers, first, counts, best = result["evaluation_log"], {}, {}, Counter(), None
    honing_cursors = {}
    if len(trace) != result["evaluations"] or len(trace) > result["budget"]:
        raise ProtocolRejected("paid count mismatch")
    for index, row in enumerate(trace):
        candidate, family = _choice(row), row["family_id"]
        if row["call_id"] != index or not feasible(*candidate, rows, len(active.members), domain_cap):
            raise ProtocolRejected("invalid paid proposal")
        if row["family_center_before_call_id"] != centers.get(family):
            raise ProtocolRejected("family centre history mismatch")
        parents, donor_family = row["parent_call_ids"], row["donor_family_id"]
        if any(type(p) is not int or not 0 <= p < index for p in parents):
            raise ProtocolRejected("invalid paid parent ancestry")
        if row["duplicate_of_call_id"] != first.get(candidate):
            raise ProtocolRejected("duplicate accounting mismatch")
        first.setdefault(candidate, index)
        if row["objective_ok"]:
            if type(row["score"]) not in (int, float) or not math.isfinite(row["score"]) or row["objective_error"] is not None:
                raise ProtocolRejected("invalid successful objective record")
            if best is None or row["score"] < best["score"]:
                best = row
        elif row["score"] is not None or not isinstance(row["objective_error"], str):
            raise ProtocolRejected("failed objective must remain explicit")
        if row["score_ms"] != row["score"]:
            raise ProtocolRejected("inconsistent scalar aliases")
        expected_donation = []
        if donor_family is not None:
            if len(parents) != 2 or donor_family == family or trace[parents[0]]["family_id"] != family or trace[parents[1]]["family_id"] != donor_family:
                raise ProtocolRejected("family donor/recipient ancestry mismatch")
            expected_donation = sorted((set(row["members"]) & set(trace[parents[1]]["members"]))
                - set(trace[parents[0]]["members"]))
        if row["donated_nodes"] != expected_donation:
            raise ProtocolRejected("invented donor-exclusive gene transfer")
        expected_leader = (donor_family is not None and row["leader"] == trace[parents[1]]["leader"]
            and row["leader"] != trace[parents[0]]["leader"])
        if row["donated_leader"] != expected_leader:
            raise ProtocolRejected("invented donated leader")
        if result["method"] == "no_donation" and donor_family is not None:
            raise ProtocolRejected("no-donation arm used a donor")
        if row["operator"] == "family_block_relink":
            if donor_family is None or candidate != _transfer(_choice(trace[parents[0]]), _choice(trace[parents[1]]), rows, domain_cap, 2):
                raise ProtocolRejected("block relinking does not match its paid parents")
            origin = row["path_origin_call_id"]
            if type(origin) is not int or not 0 <= origin < index or trace[origin]["family_id"] != family:
                raise ProtocolRejected("path origin is not an earlier paid recipient")
            if row["path_step"] == 0:
                if origin != parents[0] or origin != centers.get(family):
                    raise ProtocolRejected("path does not start at the paid family centre")
            elif row["path_step"] == 1:
                previous = trace[parents[0]]
                if (previous.get("path_origin_call_id") != origin or previous.get("path_step") != 0
                        or previous.get("parent_call_ids", [None, None])[1] != parents[1]):
                    raise ProtocolRejected("paid path continuation has changed ancestry")
            else:
                raise ProtocolRejected("unknown path step")
        if row["operator"] in ("directed_honing", "local_first_improvement", "recipient_only_control"):
            if len(parents) != 1 or parents[0] != centers.get(family):
                raise ProtocolRejected("honing must compare its current paid centre")
            options = neighbors(_choice(trace[parents[0]]), rows, domain_cap)
            position = row["neighbor_index"]
            if type(position) is not int or not 0 <= position < len(options) or row["neighborhood_size"] != len(options) or candidate != options[position]:
                raise ProtocolRejected("honing does not match its ordered feasible neighbour")
            if position != honing_cursors.get(parents[0], 0):
                raise ProtocolRejected("honing skipped unpaid ordered neighbours")
            honing_cursors[parents[0]] = position+1
            if row["family_center_replaced"] != (_score(row) < _score(trace[parents[0]])):
                raise ProtocolRejected("honing did not use its paid first-improvement comparison")
        if row["family_center_replaced"]:
            previous, reason = centers.get(family), row["family_update_reason"]
            if reason == "paid_initialization":
                if previous is not None:
                    raise ProtocolRejected("family initialized twice")
            elif reason == "strict_objective_improvement":
                if previous is None or not _score(row) < _score(trace[previous]):
                    raise ProtocolRejected("family accepted a non-improving candidate")
            elif reason == "paid_explorer_reseed":
                if row["operator"] not in ("independent_scout", "swim_relocation") or parents:
                    raise ProtocolRejected("explorer reseed has copied paid ancestry")
            else:
                raise ProtocolRejected("unknown family replacement reason")
            centers[family] = index
        elif row["family_update_reason"] is not None:
            raise ProtocolRejected("non-replacement has a replacement reason")
        counts[row["operator"]] += 1
    if result["operator_counts"] != dict(counts) or result["family_centers"] != {str(f):i for f,i in centers.items()}:
        raise ProtocolRejected("operator or terminal family accounting mismatch")
    if result["duplicates"] != sum(r["duplicate_of_call_id"] is not None for r in trace) or result["failed_objective_calls"] != sum(not r["objective_ok"] for r in trace):
        raise ProtocolRejected("failed or duplicate call accounting mismatch")
    selected = None if best is None else dict(members=best["members"], leader=best["leader"], score=best["score"], call_id=best["call_id"])
    if result["selected"] != selected or result["selected_call_id"] != (None if best is None else best["call_id"]) or result["selected_score"] != (None if best is None else best["score"]):
        raise ProtocolRejected("selected endpoint is not the first best paid candidate")
    if result["members"] != (None if best is None else best["members"]) or result["leader"] != (None if best is None else best["leader"]):
        raise ProtocolRejected("public selected geometry disagrees with paid endpoint")
    changed = best is not None and _choice(best) != (active.members, active.leader)
    proposal = (Configuration(active.chain, active.epoch+1, tuple(best["members"]), best["leader"], active.digest).to_dict()) if changed else None
    if result["candidate"] != proposal or result["changed"] != changed or result["installed"] is not False:
        raise ProtocolRejected("proposal is not a passive next-epoch suggestion")
    return dict(valid=True, paid_calls=len(trace), failed_calls=result["failed_objective_calls"],
        duplicate_calls=result["duplicates"], actual_donated_gene_calls=sum(bool(r["donated_nodes"]) for r in trace),
        scope="structural trace replay only; objective values and telemetry authenticity require separate checks")
