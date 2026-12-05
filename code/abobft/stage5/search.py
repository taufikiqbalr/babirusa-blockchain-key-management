"""Transparent optimizer adaptations for the Stage 5 development comparison.

All paid states are the same sorted validator set plus an admitted leader;
availability, committee size, domain capacity, telemetry, forecast, and warm
start are common. GA is a direct set-and-leader adaptation. PSO/GWO/HBA/SSA use
a shared, explicitly different *latent* random-key representation and decoder.
They are algorithm adaptations, not reproductions of a published BFT variant.

The frozen Stage 4 optimizer remains untouched. Its CPU-limited version is
derived by AST insertion of one pre-objective guard only. Completed calls,
including duplicates, survive a deadline. Initialization, proposal construction,
repair, objective validation, and reporting all consume real invocation CPU.
This cooperative bound cannot interrupt an in-flight objective or setup/report
work; measured overshoot is retained instead of silently truncating timings.
"""
from __future__ import annotations

import ast
from collections import Counter
import hashlib
import inspect
import math
from pathlib import Path
import random
from time import perf_counter, process_time

from ..common import Configuration, ProtocolRejected, canonical
from ..stage4 import selection as native


FROZEN_SELECTION_SHA256 = "c0f0f82bc7230460ba1d901e892714bce50d596e3ab299299864d4df7b7f24cd"
ABLATIONS = {
    "babirusa_no_family": {"enable_family": False},
    "babirusa_no_scouts": {"enable_scouts": False},
    "babirusa_no_tusk": {"enable_tusk": False},
    "babirusa_no_relocation": {"enable_relocation": False},
    "babirusa_fixed_schedule": {"adaptive_schedule": False},
}
METHODS = ("babirusa", "greedy", "local", "retain", "ga", "pso", "gwo", "hba", "ssa", *ABLATIONS)
DIRECT_METHODS = ("babirusa", "greedy", "local", "retain", "ga", *ABLATIONS)
COMMON_REPRESENTATION = "canonical sorted admitted committee plus one selected leader"
BASELINE_PARAMETERS = {
    "ga": dict(population_size=8, tournament_size=2, crossover="uniform parental set ordering",
        member_mutation_probability="1/committee_size", leader_mutation_probability="1/committee_size",
        replacement="replace worst only when offspring score is lower"),
    "pso": dict(population_size=8, inertia=0.729, cognitive=1.49445, social=1.49445,
        velocity_limit=0.5, boundary="clip coordinates to [0,1]"),
    "gwo": dict(population_size=8, leaders=3, a="2*(1-resource_fraction)",
        update="mean of three leader minus A*abs(C*leader-current)", boundary="clip to [0,1]"),
    "hba": dict(population_size=8, beta=6.0, density_initial=2.0,
        density="2*exp(-resource_fraction)", direction="equiprobable -1 or +1",
        phase="equiprobable digging or honey", replacement="greedy per agent",
        intensity="U(0,1)*squared_neighbor_distance/(4*pi*(squared_best_distance+1e-12))",
        boundary="clip to [0,1]"),
    "ssa": dict(population_size=8, leader_fraction=0.5,
        c1="2*exp(-(4*resource_fraction)**2)", leader="best plus or minus c1*U(0,1)",
        follower="(current+updated_previous)/2", boundary="clip to [0,1]"),
}
PRIMARY_SOURCES = {
    "gwo": ["https://doi.org/10.1016/j.advengsoft.2013.12.007", "https://seyedalimirjalili.com/gwo"],
    "hba": ["https://doi.org/10.1016/j.matcom.2021.08.013",
        "https://www.mathworks.com/matlabcentral/fileexchange/98204-honey-badger-algorithm"],
    "ssa": ["https://doi.org/10.1016/j.advengsoft.2017.07.002", "https://seyedalimirjalili.com/ssa"],
    "pso": ["https://doi.org/10.1109/4235.985692"],
    # Direct GA is an explicit generic engineering adaptation, not the genetic
    # PBFT algorithm from another article or a reproduction of its results.
    "ga": [],
}


class _CPUStopped(Exception):
    def __init__(self, paid, counts, objective_cpu, baseline, policy):
        self.paid = paid
        self.counts = counts
        self.objective_cpu = objective_cpu
        self.baseline = baseline
        self.policy = policy


def _instrument_native():
    """Compile an additive native copy with one syntactic insertion.

    This is code instrumentation, not result or fitness memoization. No global
    in the frozen module is changed. Hash mismatch refuses silent drift.
    Compilation happens once during module import and is reported separately.
    """
    began = process_time()
    source_path = Path(inspect.getsourcefile(native.optimize))
    actual = hashlib.sha256(source_path.read_bytes()).hexdigest()
    if actual != FROZEN_SELECTION_SHA256:
        raise RuntimeError("Stage 4 selection source changed; review CPU instrumentation before reuse")
    tree = ast.parse(inspect.getsource(native.optimize))
    function = tree.body[0]
    function.name = "_native_with_cpu_guard"
    function.args.args.append(ast.arg(arg="_stage5_guard"))
    nested = [item for item in function.body if isinstance(item, ast.FunctionDef) and item.name == "evaluate"]
    if len(nested) != 1 or not isinstance(nested[0].body[0], ast.Nonlocal):
        raise RuntimeError("unexpected native optimizer layout")
    guard = ast.parse("_stage5_guard(paid, counts, objective_cpu, baseline, p)").body[0]
    # Keep the original nonlocal declaration first, followed by the only new
    # executable statement. All update rules and all RNG calls are unchanged.
    nested[0].body.insert(1, guard)
    ast.fix_missing_locations(tree)
    namespace = dict(native.__dict__)
    exec(compile(tree, str(source_path)+"#stage5-cpu-guard", "exec"), namespace)
    return namespace[function.name], 1000*(process_time()-began)


_NATIVE_CPU, IMPORT_INSTRUMENTATION_CPU_MS = _instrument_native()


def _complete_result(snapshot, active, policy, method, seed, paid, counts,
        objective_cpu, baseline, cpu_start, wall_start, *, stopped=False, reason=None):
    """Report only the best actually paid feasible choice, never a free probe."""
    if not paid:
        return dict(candidate=None, changed=False, method=method, seed=seed,
            evaluations=0, evaluation_log=[], selected_score=baseline["score_ms"],
            baseline_score=baseline["score_ms"], retain_forecast=baseline, forecast=dict(baseline),
            cpu_ms=1000*(process_time()-cpu_start), wall_ms=1000*(perf_counter()-wall_start),
            paid_objective_cpu_ms=objective_cpu, operator_counts=dict(counts),
            native_forecast_accounting=dict(paid_candidate_calls=0, retention_assessments=1,
                report_assessments=0, total_calls=1), budget=policy["budget"],
            reason=reason or "cpu_deadline_before_first_paid_candidate", cpu_boundary_stop=stopped,
            installed=False, telemetry_scope="observed_available_candidates_no_fault_oracle")
    best = min(paid, key=lambda row: (row["score_ms"], row["call_id"]))
    members, leader = tuple(best["members"]), best["leader"]
    changed = (members, leader) != (active.members, active.leader)
    complete = native.forecast(snapshot, active, members, leader, policy, switching=changed)
    candidate = Configuration(active.chain, active.epoch+1, members, leader, active.digest)
    credits = {}
    for row in paid:
        if "operator_credit_after" in row:
            credits[row["operator"]] = row["operator_credit_after"]
    result = dict(candidate=candidate.to_dict(), changed=changed, method=method, seed=seed,
        evaluations=len(paid), evaluation_log=paid, selected_score=best["score_ms"],
        selected_call_id=best["call_id"], first_feasible_score=paid[0]["score_ms"],
        baseline_score=baseline["score_ms"], retain_forecast=baseline, forecast=complete,
        cpu_ms=0.0, wall_ms=0.0, paid_objective_cpu_ms=objective_cpu,
        operator_counts=dict(counts), budget=policy["budget"], operator_credits=credits,
        native_forecast_accounting=dict(paid_candidate_calls=len(paid), retention_assessments=1,
            report_assessments=1, total_calls=len(paid)+2),
        score_convention="paid scores exclude search CPU; final forecast charges measured invocation CPU",
        cpu_measurement_scope="entire wrapper invocation through result construction; final stamps excluded",
        telemetry_scope="observed_available_candidates_no_fault_oracle", installed=False,
        cpu_boundary_stop=stopped)
    canonical(result)
    cpu_ms = 1000*(process_time()-cpu_start)
    _charge_cpu(complete, snapshot, policy, cpu_ms)
    result["cpu_ms"] = cpu_ms
    result["wall_ms"] = 1000*(perf_counter()-wall_start)
    return result


def _charge_cpu(complete, snapshot, policy, cpu_ms):
    old_cpu = complete.get("search_cpu_ms", 0.0)
    complete["search_cpu_ms"] = cpu_ms
    complete["visibility_ms"] += cpu_ms-old_cpu
    complete["weighted_visibility_ms"] = complete["visibility_ms"]
    complete["predicted_late_fraction"], complete["deadline_age_scope"] = native._deadline_fraction(
        snapshot, complete["visibility_ms"], policy)
    complete["deadline_loss_ms"] = policy["deadline_weight"]*policy["horizon_ms"]*complete["predicted_late_fraction"]
    complete["score_ms"] = complete["weighted_visibility_ms"] + complete["deadline_loss_ms"]


def _decode_keys(vector, nodes, rows, size, cap):
    """Shared score-free repair: highest member keys, then leader keys.

    Ties are broken only by public identity. Domain-cap skips are reported;
    no telemetry ranks or objective values enter this decoder.
    """
    count = len(nodes)
    if len(vector) != 2*count or any(not math.isfinite(value) for value in vector):
        raise ProtocolRejected("invalid random-key proposal")
    order = sorted(range(count), key=lambda i: (-vector[i], nodes[i]))
    domains, selected, skipped = Counter(), [], 0
    for i in order:
        domain = rows[nodes[i]]["domain"]
        if domains[domain] >= cap:
            skipped += 1
            continue
        domains[domain] += 1
        selected.append(i)
        if len(selected) == size:
            break
    if len(selected) != size:
        raise ProtocolRejected("no eligible committee satisfies the domain capacity")
    members = tuple(sorted(nodes[i] for i in selected))
    leader_i = min(selected, key=lambda i: (-vector[count+i], nodes[i]))
    return (members, nodes[leader_i]), skipped


def _encode_warm(choice, nodes):
    members, leader = choice
    # A fixed, score-free representative that decodes to the exact native warm
    # candidate. It consumes no extra random numbers or objective evaluations.
    return [0.75 if node in members else 0.25 for node in nodes] + [
        0.75 if node == leader else 0.25 for node in nodes]


def _clip(vector):
    return [min(1.0, max(0.0, value)) for value in vector]


def _run_adaptation(snapshot, active, policy, seed, method, cpu_start, wall_start,
        deadline=None):
    rows, p = native._inputs(snapshot, active, policy)
    size, cap, budget = len(active.members), p["domain_cap"], p["budget"]
    rng = random.Random(seed)
    original = (active.members, active.leader)
    baseline = native.forecast(snapshot, active, *original, p)
    try:
        warm = original if native._feasible(*original, rows, size, cap) else native._draw(
            rows, size, cap, rng, native._ranked(rows))
    except ProtocolRejected:
        return _complete_result(snapshot, active, p, method, seed, [], {}, 0.0,
            baseline, cpu_start, wall_start, reason="no_feasible_available_committee")
    population_size = p.get("population_size", 8)
    if type(population_size) is not int or not 3 <= population_size <= 10000:
        raise ProtocolRejected("population_size must be an integer from 3 through 10000")
    population_size = min(population_size, budget)
    paid, counts = [], Counter()
    objective_cpu, decoder_calls, skipped_domains, proposal_count = 0.0, 0, 0, 0

    def evaluate(choice, operator, parents=(), latent=None, repair_skips=0):
        nonlocal objective_cpu
        if deadline is not None and process_time() >= deadline:
            raise _CPUStopped(paid, counts, objective_cpu, baseline, p)
        if len(paid) >= budget:
            raise RuntimeError("adaptation exceeded evaluation ceiling")
        members, leader = choice
        if not native._feasible(members, leader, rows, size, cap):
            raise ProtocolRejected("adaptation produced an infeasible paid committee")
        if any(type(i) is not int or not 0 <= i < len(paid) for i in parents):
            raise ProtocolRejected("adaptation parent is not an earlier paid candidate")
        stamp = process_time()
        value = native.forecast(snapshot, active, members, leader, p, switching=choice != original)
        objective_cpu += 1000*(process_time()-stamp)
        row = dict(call_id=len(paid), operator=operator, members=list(members), leader=leader,
            score_ms=value["score_ms"], forecast=value, parent_call_ids=list(dict.fromkeys(parents)),
            family_id=None, donor_family_id=None, donated_nodes=[], domain_capacity_skips=repair_skips)
        if latent is not None:
            row["latent_keys"] = list(latent)
        paid.append(row)
        counts[operator] += 1
        return row

    def resource_fraction():
        if deadline is not None:
            return min(1.0, max(0.0, (process_time()-cpu_start)/(deadline-cpu_start)))
        return min(1.0, len(paid)/budget)

    nodes = sorted(node for node in rows if rows[node]["available"])
    dimensions = 2*len(nodes)
    population = []
    best = None
    stopped = False
    index, generation = 0, 0
    try:
        row = evaluate(warm, "incumbent")
        best = row
        population.append(dict(vector=_encode_warm(warm, nodes), row=row,
            personal_vector=_encode_warm(warm, nodes), personal=row,
            velocity=[0.0]*dimensions))
        for _ in range(1, population_size):
            if method == "ga":
                proposal_count += 1
                candidate = native._draw(rows, size, cap, rng)
                row = evaluate(candidate, "population_seed")
                vector = _encode_warm(candidate, nodes)
            else:
                vector = [rng.random() for _ in range(dimensions)]
                candidate, skipped = _decode_keys(vector, nodes, rows, size, cap)
                decoder_calls += 1
                skipped_domains += skipped
                proposal_count += 1
                row = evaluate(candidate, "population_seed", latent=vector, repair_skips=skipped)
            population.append(dict(vector=vector, row=row, personal_vector=list(vector),
                personal=row, velocity=[0.0]*dimensions))
            if row["score_ms"] < best["score_ms"]:
                best = row

        while len(paid) < budget:
            # Also guard at step entry: a complex proposal is fully charged,
            # and the guard in evaluate catches a deadline crossed by repair.
            if deadline is not None and process_time() >= deadline:
                raise _CPUStopped(paid, counts, objective_cpu, baseline, p)
            index %= len(population)
            current = population[index]
            fraction = resource_fraction()
            if method == "ga":
                def tournament():
                    return min(rng.sample(population, min(2, len(population))),
                        key=lambda item: (item["row"]["score_ms"], item["row"]["call_id"]))
                first, second = tournament(), tournament()
                one, two = first["row"], second["row"]
                # Direct parental sets, no hidden fitness ranking or key-space
                # arithmetic. Filling and all domain repair are score-free.
                preferred = []
                for left, right in zip(one["members"], two["members"]):
                    preferred.extend((left, right) if rng.random() < 0.5 else (right, left))
                rng.shuffle(preferred)
                members, leader = native._draw(rows, size, cap, rng, preferred)
                inherited = one["leader"] if rng.random() < 0.5 else two["leader"]
                leader = inherited if inherited in members else leader
                if rng.random() < 1.0/size:
                    alternatives = list(native._neighbors((members, leader), rows, cap))
                    if alternatives:
                        members, leader = rng.choice(alternatives)
                if rng.random() < 1.0/size:
                    leader = rng.choice(members)
                proposal_count += 1
                row = evaluate((members, leader), "ga_crossover_mutation", (one["call_id"], two["call_id"]))
                worst = max(population, key=lambda item: (item["row"]["score_ms"], item["row"]["call_id"]))
                if row["score_ms"] < worst["row"]["score_ms"]:
                    worst["row"] = row
            else:
                vector = current["vector"]
                if method == "pso":
                    guide = min(population, key=lambda item: item["personal"]["score_ms"])
                    velocity = [max(-0.5, min(0.5, 0.729*old +
                        1.49445*rng.random()*(personal-x) +
                        1.49445*rng.random()*(global_x-x)))
                        for old, personal, global_x, x in zip(current["velocity"],
                            current["personal_vector"], guide["personal_vector"], vector)]
                    proposal = _clip([x+v for x, v in zip(vector, velocity)])
                    parents = (current["row"]["call_id"], current["personal"]["call_id"],
                        guide["personal"]["call_id"])
                    operator = "pso_velocity"
                elif method == "gwo":
                    guides = sorted(population, key=lambda item: item["row"]["score_ms"])[:3]
                    # A budget smaller than three still defines a valid small
                    # comparison; repeated guide IDs are transparently merged.
                    guides += [guides[-1]]*(3-len(guides))
                    a = 2.0*(1.0-fraction)
                    proposed = []
                    for d, x in enumerate(vector):
                        points = []
                        for guide in guides:
                            A, C = 2*a*rng.random()-a, 2*rng.random()
                            guide_x = guide["vector"][d]
                            points.append(guide_x-A*abs(C*guide_x-x))
                        proposed.append(sum(points)/3.0)
                    proposal = _clip(proposed)
                    parents = (current["row"]["call_id"], *(item["row"]["call_id"] for item in guides))
                    operator = "gwo_three_leader"
                elif method == "hba":
                    guide = min(population, key=lambda item: item["row"]["score_ms"])
                    neighbor = population[(index+1) % len(population)]
                    distance_squared = math.fsum((x-y)**2 for x,y in zip(vector, guide["vector"]))
                    neighbor_squared = math.fsum((x-y)**2 for x,y in zip(vector, neighbor["vector"]))
                    intensity = rng.random()*neighbor_squared/(4*math.pi*(distance_squared+1e-12))
                    density, direction = 2.0*math.exp(-fraction), rng.choice((-1.0, 1.0))
                    digging = rng.random() < 0.5
                    proposed = []
                    for x, guide_x in zip(vector, guide["vector"]):
                        distance = guide_x-x
                        if digging:
                            r3, r4, r5 = rng.random(), rng.random(), rng.random()
                            proposed.append(guide_x + direction*6.0*intensity*guide_x +
                                direction*r3*density*distance*abs(math.cos(2*math.pi*r4)*
                                    (1-math.cos(2*math.pi*r5))))
                        else:
                            proposed.append(guide_x+direction*rng.random()*density*distance)
                    proposal = _clip(proposed)
                    parents = (current["row"]["call_id"], guide["row"]["call_id"], neighbor["row"]["call_id"])
                    operator = "hba_digging" if digging else "hba_honey"
                else:  # SSA; retain the best-ever paid food position.
                    guide_vector = best.get("latent_keys", _encode_warm(
                        (tuple(best["members"]), best["leader"]), nodes))
                    if index < len(population)/2:
                        c1 = 2.0*math.exp(-(4*fraction)**2)
                        proposal = _clip([x + c1*rng.random()*rng.choice((-1.0,1.0)) for x in guide_vector])
                        parents = (current["row"]["call_id"], best["call_id"])
                        operator = "ssa_leader"
                    else:
                        previous = population[index-1]
                        proposal = _clip([(x+y)/2.0 for x,y in zip(vector, previous["vector"])])
                        parents = (current["row"]["call_id"], previous["row"]["call_id"])
                        operator = "ssa_follower"
                candidate, skipped = _decode_keys(proposal, nodes, rows, size, cap)
                decoder_calls += 1
                skipped_domains += skipped
                proposal_count += 1
                row = evaluate(candidate, operator, parents, latent=proposal, repair_skips=skipped)
                if method != "hba" or row["score_ms"] < current["row"]["score_ms"]:
                    current["vector"], current["row"] = proposal, row
                if method == "pso":
                    current["velocity"] = velocity
                    if row["score_ms"] < current["personal"]["score_ms"]:
                        current["personal_vector"], current["personal"] = proposal, row
            if row["score_ms"] < best["score_ms"]:
                best = row
            index += 1
            generation += index % len(population) == 0
    except _CPUStopped:
        stopped = True
    result = _complete_result(snapshot, active, p, method, seed, paid, counts,
        objective_cpu, baseline, cpu_start, wall_start, stopped=stopped)
    result["repair_accounting"] = dict(decoded_key_proposals=decoder_calls,
        domain_capacity_skips=skipped_domains, generated_proposals=proposal_count,
        objective_calls_in_repair=0, duplicate_candidates_re_evaluated=True)
    result["completed_generations"] = generation if population else 0
    result["population_size"] = len(population)
    return result


def run_search(snapshot, active, policy, seed, method, budget_kind="evaluations", cpu_limit_ms=None):
    """Run a fully accounted search under an evaluation ceiling or CPU bound.

    ``policy['budget']`` is a safety ceiling in both modes. For a CPU comparison
    it must be declared high enough not to bind; ``evaluation_ceiling_reached``
    reveals violations of that requirement. CPU is measured with process_time,
    not wall-clock pausing. Cheap controls finish naturally and are not padded.
    """
    cpu_start, wall_start = process_time(), perf_counter()
    if method not in METHODS or type(seed) is not int:
        raise ProtocolRejected("unknown Stage 5 method or noninteger seed")
    if budget_kind not in ("evaluations", "cpu"):
        raise ProtocolRejected("budget_kind must be evaluations or cpu")
    if budget_kind == "cpu":
        if type(cpu_limit_ms) not in (int,float) or not math.isfinite(cpu_limit_ms) or cpu_limit_ms <= 0:
            raise ProtocolRejected("cpu_limit_ms must be a positive finite number")
        deadline = cpu_start+cpu_limit_ms/1000.0
    else:
        if cpu_limit_ms is not None:
            raise ProtocolRejected("cpu_limit_ms is only applicable to CPU budgets")
        deadline = None
    policy = dict(policy)
    policy.update(ABLATIONS.get(method, {}))
    # Validate before dispatch, also for the native early-return branches.
    _, validated = native._inputs(snapshot, active, policy)
    native_method = "babirusa" if method in ABLATIONS else method
    if method in DIRECT_METHODS and method != "ga":
        if deadline is None:
            result = native.optimize(snapshot, active, policy, seed, native_method)
        else:
            def guard(paid, counts, objective_cpu, baseline, effective):
                if process_time() >= deadline:
                    raise _CPUStopped(paid, counts, objective_cpu, baseline, effective)
            try:
                result = _NATIVE_CPU(snapshot, active, policy, seed, native_method, guard)
                result["cpu_boundary_stop"] = False
            except _CPUStopped as stopped:
                result = _complete_result(snapshot, active, stopped.policy, method, seed,
                    stopped.paid, stopped.counts, stopped.objective_cpu, stopped.baseline,
                    cpu_start, wall_start, stopped=True)
    else:
        result = _run_adaptation(snapshot, active, policy, seed, method, cpu_start, wall_start, deadline)
    result["method"] = method
    result["budget_kind"] = budget_kind
    result["cpu_limit_ms"] = cpu_limit_ms
    result.setdefault("cpu_boundary_stop", False)
    result["evaluation_ceiling_reached"] = result["evaluations"] >= validated["budget"]
    result["frozen_stage4_selection_sha256"] = FROZEN_SELECTION_SHA256
    result["representation"] = COMMON_REPRESENTATION
    result["latent_representation"] = ("direct set-and-leader" if method in DIRECT_METHODS
        else "2*available_nodes continuous member/leader priorities, shared highest-key cap decoder")
    result["representation_limit"] = "same evaluated phenotype and constraints; direct versus random-key latent spaces differ"
    result["algorithm_adaptation"] = ("frozen Stage 4 native optimizer with declared mechanism ablation" if method in ABLATIONS
        else "frozen Stage 4 native optimizer" if method in DIRECT_METHODS and method != "ga"
        else "generic direct-set genetic committee adaptation; not reproduction of a published genetic-PBFT protocol" if method == "ga"
        else "continuous-key algorithm adaptation to committee selection; not reproduction of a published BFT protocol")
    if method in BASELINE_PARAMETERS:
        result["adaptation_parameters"] = dict(BASELINE_PARAMETERS[method])
        result["primary_source_links"] = PRIMARY_SOURCES[method]
    result["effective_operator_flags"] = {name:validated[name] for name in (
        "enable_scouts", "enable_family", "enable_tusk", "enable_relocation", "adaptive_schedule")}
    result["cpu_bound_scope"] = "cooperative pre-objective and step boundaries; setup, one in-flight objective, and reporting can exceed cap"
    result["module_import_instrumentation_cpu_ms"] = IMPORT_INSTRUMENTATION_CPU_MS
    result["paid_duplicates_retained"] = True
    result["nonsearch_forecast_calls"] = result["native_forecast_accounting"]["total_calls"]-result["evaluations"]
    # The controller also measures external invocation duration. This final
    # stamp charges wrapper validation and metadata work omitted by native's
    # internal timer; no duplicated forecast is required to add its CPU cost.
    external_cpu = 1000*(process_time()-cpu_start)
    external_wall = 1000*(perf_counter()-wall_start)
    result["native_internal_cpu_ms"] = result["cpu_ms"]
    result["external_cpu_ms"] = external_cpu
    result["external_wall_ms"] = external_wall
    result["cpu_ms"] = external_cpu
    result["wall_ms"] = external_wall
    result["cpu_overshoot_ms"] = max(0.0, external_cpu-cpu_limit_ms) if deadline is not None else 0.0
    if result["candidate"] is not None:
        _charge_cpu(result["forecast"], snapshot, validated, external_cpu)
    return result
