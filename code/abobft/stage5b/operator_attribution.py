"""Matched-parent operator microtrials, separate from optimizer superiority.

Parent centres and opportunity seeds are generated before outcomes. Every arm
then pays for its own parent assessments and offspring, including duplicates.
Offspring never replace the matched parents: these experiments measure
conditional variation operators, not an end-to-end optimizer or BFT service.
The frozen native donation, island relocation and random-neighbour refinement
rules are adapted only into isolated calls; no frozen source is modified.
"""
from __future__ import annotations

from collections import Counter, defaultdict
from copy import deepcopy
import hashlib
import itertools
import json
import math
from pathlib import Path
import random
import statistics
import time

from abobft.common import Configuration, ProtocolRejected, canonical, digest
from abobft.stage4 import selection
from abobft.stage5.benchmarks import make_case


PUBLIC_SEEDS = tuple(range(2026110401, 2026110413))
GROUPS = {
    "family": ("family_donation", "ordinary_recombination", "recipient_only_neighbor"),
    "relocation": ("island_relocation", "independent_scout"),
    "refinement": ("tusk_refinement", "uniform_feasible_neighbor"),
}
DEFAULT_PROFILES = ("reference_degraded_8_n4", "stable_16_n4", "degraded_16_n4",
    "parent_bottleneck_16_n4", "root_backlog_32_n7", "degraded_32_n7")
DEFAULT_REGIMES = (("evaluations", 40), ("evaluations", 120), ("cpu", 2.0), ("cpu", 5.0))
NATIVE_OBJECTIVE = "unchanged_stage4_forecast"
NATIVE_SELECTION_SHA256 = "c0f0f82bc7230460ba1d901e892714bce50d596e3ab299299864d4df7b7f24cd"


def _seed(*parts):
    return int.from_bytes(hashlib.sha256(canonical(list(parts))).digest()[:8], "big")


def _choice(value):
    if not isinstance(value, dict):
        raise ProtocolRejected("parent centre must be a JSON object")
    return tuple(value["members"]), value["leader"]


def prepare_context(snapshot, active, policy, seed, *, opportunities=512):
    """Score-free common family centres and independent opportunity substreams."""
    rows, p = selection._inputs(snapshot, active, policy)
    if type(seed) is not int or type(opportunities) is not int or not 1 <= opportunities <= 100000:
        raise ProtocolRejected("invalid attribution context seed or opportunity count")
    rng = random.Random(_seed("matched_centres", seed))
    size, cap = len(active.members), p["domain_cap"]
    original = (active.members, active.leader)
    warm = original if selection._feasible(*original, rows, size, cap) else selection._draw(
        rows, size, cap, rng, selection._ranked(rows))
    centres = [warm]
    for _ in range(2):
        candidate = selection._draw(rows, size, cap, rng)
        for _ in range(32):
            if candidate not in centres:
                break
            candidate = selection._draw(rows, size, cap, rng)
        centres.append(candidate)
    return dict(schema="stage5b/matched-parent-context/v1", seed=seed,
        snapshot_hash=digest(snapshot), active_digest=active.digest,
        centres=[dict(members=list(members), leader=leader) for members, leader in centres],
        opportunities=[dict(opportunity_id=i, recipient_family=i % 3,
            donor_family=(i % 3+1+(i//3) % 2) % 3,
            variation_seed=_seed("variation_opportunity", seed, i)) for i in range(opportunities)],
        setup="three paid parent centres in every arm; relocation also pays four repeated best-centre calls",
        outcome_access="centres and opportunity seeds prepared without objective evaluations",
        parent_policy="fixed centres; offspring never become parents; no complete search claim")


def _proposal(operator, recipient, donor, rows, size, cap, rng):
    """One score-free variation call, with explicit generation work."""
    members, leader = recipient
    meta = dict(generated_candidates=1, uses_donor=False)
    if operator == "family_donation":
        meta["uses_donor"] = True
        donor_members, donor_leader = donor
        donor_exclusive = sorted(set(donor_members)-set(members))
        rng.shuffle(donor_exclusive)
        mixed = list(members)
        rng.shuffle(mixed)
        preferred = donor_exclusive[:1]+mixed[:max(0, size-1)]+list(donor_members)
        selected, selected_leader = selection._draw(rows, size, cap, rng, preferred)
        if donor_leader in selected and rng.random() < 0.5:
            selected_leader = donor_leader
        candidate = selected, selected_leader
    elif operator == "ordinary_recombination":
        meta["uses_donor"] = True
        donor_members, donor_leader = donor
        # Ordinary mixed parental ordering has no donor-exclusive priority.
        preferred = []
        for left, right in zip(members, donor_members):
            preferred.extend((left,right) if rng.random() < 0.5 else (right,left))
        rng.shuffle(preferred)
        selected, selected_leader = selection._draw(rows, size, cap, rng, preferred)
        inherited = leader if rng.random() < 0.5 else donor_leader
        candidate = selected, inherited if inherited in selected else selected_leader
    elif operator in ("recipient_only_neighbor", "tusk_refinement", "uniform_feasible_neighbor"):
        # Frozen tusk refinement is already exactly this uniform feasible
        # neighbour sampler. The named null control is intentionally identical.
        neighbors = list(selection._neighbors(recipient, rows, cap))
        candidate = rng.choice(neighbors) if neighbors else recipient
        meta["feasible_neighbor_count"] = len(neighbors)
    elif operator == "independent_scout":
        candidate = selection._draw(rows, size, cap, rng)
    elif operator == "island_relocation":
        candidate = selection._draw(rows, size, cap, rng)
        required = max(1, size//2)
        for _ in range(20):
            if len(set(candidate[0])-set(members)) >= required:
                break
            candidate = selection._draw(rows, size, cap, rng)
            meta["generated_candidates"] += 1
        meta["required_new_member_count"] = required
        meta["relocation_distance_satisfied"] = len(set(candidate[0])-set(members)) >= required
    else:
        raise ProtocolRejected("unknown attribution variation operator")
    meta["new_members_from_recipient"] = sorted(set(candidate[0])-set(members))
    meta["removed_recipient_members"] = sorted(set(members)-set(candidate[0]))
    meta["replacement_count"] = len(meta["new_members_from_recipient"])
    return candidate, meta


def run_operator_pair(snapshot, active, policy, parent_states, seed, operator,
        budget_kind="evaluations", paid_budget=40, cpu_limit_ms=None, *, objective=None):
    """Execute one controlled arm on shared parents and variation opportunities.

    Counts include every actual parent, stagnation-setup and offspring objective
    call. CPU targets charge validation, variation, repair and output creation;
    checks occur before objectives and cannot interrupt setup/reporting or an
    objective already in flight. A result with no operator samples stays raw
    and is not silently imputed as successful operator performance.
    """
    cpu_start, wall_start = time.process_time(), time.perf_counter()
    rows, p = selection._inputs(snapshot, active, policy)
    groups = [name for name, methods in GROUPS.items() if operator in methods]
    if not groups or type(seed) is not int or type(paid_budget) is not int or not 1 <= paid_budget <= 100000:
        raise ProtocolRejected("invalid operator, seed or paid budget")
    if budget_kind not in ("evaluations", "cpu"):
        raise ProtocolRejected("attribution budget kind must be evaluations or cpu")
    if budget_kind == "cpu":
        if type(cpu_limit_ms) not in (int,float) or not math.isfinite(cpu_limit_ms) or cpu_limit_ms <= 0:
            raise ProtocolRejected("invalid attribution CPU target")
        deadline = cpu_start+cpu_limit_ms/1000
    elif cpu_limit_ms is not None:
        raise ProtocolRejected("CPU target supplied in evaluation-count mode")
    else:
        deadline = None
    if (not isinstance(parent_states, dict) or parent_states.get("seed") != seed
            or parent_states.get("snapshot_hash") != digest(snapshot)
            or parent_states.get("active_digest") != active.digest
            or not isinstance(parent_states.get("centres"), list) or len(parent_states["centres"]) != 3
            or not isinstance(parent_states.get("opportunities"), list)):
        raise ProtocolRejected("attribution context does not bind public snapshot/configuration/seed")
    centres = [_choice(value) for value in parent_states["centres"]]
    if any(not selection._feasible(*candidate, rows, len(active.members), p["domain_cap"]) for candidate in centres):
        raise ProtocolRejected("infeasible matched parent centre")
    opportunities = parent_states["opportunities"]
    for index, opportunity in enumerate(opportunities):
        if (not isinstance(opportunity,dict) or opportunity.get("opportunity_id") != index
                or opportunity.get("recipient_family") not in (0,1,2)
                or opportunity.get("donor_family") not in (0,1,2)
                or opportunity["recipient_family"] == opportunity["donor_family"]
                or type(opportunity.get("variation_seed")) is not int):
            raise ProtocolRejected("invalid predeclared operator opportunity")
    objective = selection.forecast if objective is None else objective
    if not callable(objective):
        raise ProtocolRejected("objective must be a callable returning finite score_ms")
    group = groups[0]
    paid, counts, objective_cpu = [], Counter(), 0.0
    stopped = False
    original = active.members, active.leader

    def evaluate(candidate, role, parents=(), opportunity=None, meta=None):
        nonlocal objective_cpu, stopped
        if len(paid) >= paid_budget:
            return None
        if deadline is not None and time.process_time() >= deadline:
            stopped = True
            return None
        if not selection._feasible(*candidate, rows, len(active.members), p["domain_cap"]):
            raise ProtocolRejected("variation produced an infeasible paid candidate")
        if any(type(i) is not int or not 0 <= i < len(paid) for i in parents):
            raise ProtocolRejected("operator ancestry must refer to earlier paid calls")
        stamp = time.process_time()
        value = objective(snapshot, active, *candidate, p, switching=candidate != original, search_cpu_ms=0)
        objective_cpu += 1000*(time.process_time()-stamp)
        if not isinstance(value,dict) or type(value.get("score_ms")) not in (int,float) or not math.isfinite(value["score_ms"]):
            raise ProtocolRejected("objective must return finite score_ms")
        members, leader = candidate
        previous_best = min((row["score_ms"] for row in paid), default=None)
        duplicate = next((row["call_id"] for row in paid
            if (tuple(row["members"]),row["leader"]) == candidate), None)
        row = dict(call_id=len(paid), role=role, operator=operator if role == "offspring" else role,
            members=list(members), leader=leader, score_ms=value["score_ms"], forecast=value,
            parent_call_ids=list(parents), duplicate_of_call_id=duplicate,
            evaluated_at_cpu_ms=1000*(time.process_time()-cpu_start), feasible=True,
            best_paid_before_ms=previous_best,
            best_paid_after_ms=value["score_ms"] if previous_best is None else min(previous_best,value["score_ms"]),
            best_ever_gain_ms=0 if previous_best is None else max(0,previous_best-value["score_ms"]))
        if role == "offspring":
            recipient, donor = paid[parents[0]], paid[parents[1]]
            exclusive = set(donor["members"])-set(recipient["members"])
            shared = sorted(set(members) & exclusive)
            row.update(opportunity_id=opportunity["opportunity_id"],
                opportunity_seed=opportunity["variation_seed"],
                recipient_family=parents[0], donor_family=parents[1],
                matched_recipient=dict(call_id=recipient["call_id"],members=recipient["members"],
                    leader=recipient["leader"],score_ms=recipient["score_ms"]),
                matched_donor=dict(call_id=donor["call_id"],members=donor["members"],
                    leader=donor["leader"],score_ms=donor["score_ms"]),
                realized_recipient_gain_ms=recipient["score_ms"]-value["score_ms"],
                positive_recipient_gain_ms=max(0,recipient["score_ms"]-value["score_ms"]),
                shared_with_donor_exclusive=shared,
                donated_nodes=shared if operator == "family_donation" else [],
                donor_imported_nodes=shared if meta["uses_donor"] else [],
                variation=meta)
        paid.append(row)
        counts[role] += 1
        return row

    for candidate in centres:
        if evaluate(candidate,"parent_assessment") is None:
            break
    complete_parents = counts["parent_assessment"] == 3
    best_parent_id = min(range(3),key=lambda i:(paid[i]["score_ms"],i)) if complete_parents else None
    if complete_parents and group == "relocation":
        for _ in range(4):
            if evaluate(centres[best_parent_id],"stagnation_repeat",(best_parent_id,)) is None:
                break
    setup_complete = complete_parents and (group != "relocation" or counts["stagnation_repeat"] == 4)
    if setup_complete:
        for opportunity in opportunities:
            if len(paid) >= paid_budget or deadline is not None and time.process_time() >= deadline:
                stopped |= deadline is not None and time.process_time() >= deadline
                break
            recipient_id = best_parent_id if group == "relocation" else opportunity["recipient_family"]
            donor_id = opportunity["donor_family"]
            if donor_id == recipient_id:
                donor_id = (recipient_id+1) % 3
            candidate, meta = _proposal(operator,centres[recipient_id],centres[donor_id],rows,
                len(active.members),p["domain_cap"],random.Random(opportunity["variation_seed"]))
            if evaluate(candidate,"offspring",(recipient_id,donor_id),opportunity,meta) is None:
                break
    offspring = [row for row in paid if row["role"] == "offspring"]
    best = min(paid,key=lambda row:(row["score_ms"],row["call_id"])) if paid else None
    initial_best = paid[best_parent_id]["score_ms"] if complete_parents else None
    result = dict(schema="stage5b/matched-parent-arm/v1",group=group,operator=operator,seed=seed,
        context_digest=digest(parent_states),snapshot_hash=digest(snapshot),
        budget_kind=budget_kind,paid_budget=paid_budget,cpu_limit_ms=cpu_limit_ms,
        evaluations=len(paid),paid_counts=dict(counts),evaluation_log=paid,
        complete_parent_assessments=complete_parents,complete_stagnation_setup=setup_complete,
        cpu_boundary_stop=bool(stopped),paid_ceiling_reached=len(paid)>=paid_budget,
        opportunity_ceiling_reached=bool(offspring) and len(offspring)==len(opportunities),
        operator_sample_valid=bool(offspring),offspring_calls=len(offspring),
        objective_cpu_ms=objective_cpu,selected_call_id=best["call_id"] if best else None,
        selected_score_ms=best["score_ms"] if best else None,initial_best_parent_score_ms=initial_best,
        best_gain_over_initial_parents_ms=max(0,initial_best-best["score_ms"]) if complete_parents else None,
        mean_signed_recipient_gain_ms=statistics.fmean(r["realized_recipient_gain_ms"] for r in offspring) if offspring else None,
        mean_positive_recipient_gain_ms=statistics.fmean(r["positive_recipient_gain_ms"] for r in offspring) if offspring else None,
        successful_offspring=sum(r["realized_recipient_gain_ms"]>1e-9 for r in offspring),
        offspring_success_fraction=sum(r["realized_recipient_gain_ms"]>1e-9 for r in offspring)/len(offspring) if offspring else None,
        duplicate_calls=sum(row["duplicate_of_call_id"] is not None for row in paid),
        score_convention="all parent/setup/offspring scores use common objective, zero search CPU; actual CPU separate",
        claim_scope="conditional fixed-parent variation microtrials; not full optimizer or BFT performance",
        family_structure="three fixed paid centres; no offspring adoption or adaptive schedule",
        failed_sample_handling="zero-sample or incomplete-context arms retained raw; no invented gain",
        extra_objective_calls=0)
    canonical(result)
    result["cpu_ms"] = 1000*(time.process_time()-cpu_start)
    result["wall_ms"] = 1000*(time.perf_counter()-wall_start)
    result["cpu_overshoot_ms"] = max(0,result["cpu_ms"]-cpu_limit_ms) if deadline is not None else 0
    return result


def attribution_plan(*, seeds=PUBLIC_SEEDS, profiles=DEFAULT_PROFILES,
        regimes=DEFAULT_REGIMES, objective_label=NATIVE_OBJECTIVE):
    seeds,profiles,regimes = tuple(seeds),tuple(profiles),tuple(regimes)
    if not seeds or len(set(seeds)) != len(seeds) or any(seed not in PUBLIC_SEEDS for seed in seeds):
        raise ValueError("attribution requires distinct reserved Stage 5b development seeds")
    if not profiles or len(set(profiles)) != len(profiles):
        raise ValueError("attribution needs distinct profiles")
    if not isinstance(objective_label,str) or not objective_label:
        raise ValueError("objective label required")
    conditions=[]
    for kind,value in regimes:
        if kind not in ("evaluations","cpu") or type(value) not in (int,float) or not math.isfinite(value) or value <= 0:
            raise ValueError("invalid attribution regime")
        if kind == "evaluations" and (type(value) is not int or value < 8):
            raise ValueError("count budget must cover three parents plus four stagnation calls and offspring")
        conditions.append(dict(kind=kind,value=value))
    if len({(row["kind"],row["value"]) for row in conditions}) != len(conditions):
        raise ValueError("duplicate attribution regime")
    maximum_count=max([value for kind,value in regimes if kind == "evaluations"]+[120])
    opportunity_count=max(512,maximum_count)
    cases=[]
    for seed in seeds:
        for profile in profiles:
            case=make_case(profile,seed)
            context_seed=_seed("attribution_context",seed,profile)
            context=prepare_context(case["snapshot"],Configuration.from_dict(case["active"]),
                case["policy"],context_seed,opportunities=opportunity_count)
            cases.append(dict(**case,context_seed=context_seed,parent_context=context))
    return dict(schema="stage5b/operator-attribution-plan/v1",scope="fresh-development conditional fixed-parent operator attribution",
        objective_label=objective_label,public_seeds=list(seeds),profiles=list(profiles),
        groups={key:list(value) for key,value in GROUPS.items()},regimes=conditions,cases=cases,
        cpu_paid_ceiling=opportunity_count+7,opportunities_per_case=opportunity_count,
        invocation_count=len(cases)*sum(len(operators) for operators in GROUPS.values())*len(conditions),
        plan_before_outcomes=True,objective_bonus_for_biological_labels=False,
        common_randomness="fixed scored parents plus pre-generated per-opportunity seeds; within-operator draw counts cannot shift later opportunities",
        stage4_source_sha256=NATIVE_SELECTION_SHA256,
        limitations=["synthetic observed telemetry; fixed parents and no offspring adoption",
            "tusk and uniform feasible neighbour are intentionally identical controls",
            "recipient-only neighbor does not read donor; inherited donor overlap can occur by chance",
            "relocation pays four duplicate setup calls; comparisons are within each operator group",
            "CPU targets cooperative; actual reporting/setup/objective overruns retained",
            "no new consensus, security, service, complete optimizer or held-out superiority evidence"])


def _paired_summary(endpoints):
    """Seed-level descriptive contrasts; every unmatched/zero sample reported."""
    reference={"family":"family_donation","relocation":"island_relocation","refinement":"tusk_refinement"}
    grouped=defaultdict(dict)
    for row in endpoints:
        grouped[(row["budget_kind"],row["budget_value"],row["group"],row["case_id"])][row["operator"]]=row
    output=[]
    for group,operators in GROUPS.items():
        for kind,value in sorted({(row["budget_kind"],row["budget_value"]) for row in endpoints}):
            for baseline in operators[1:]:
                seed_deltas=defaultdict(list)
                wins=ties=losses=excluded=0
                for (k,v,g,case), arms in grouped.items():
                    if (k,v,g) != (kind,value,group):
                        continue
                    a,b=arms.get(reference[group]),arms.get(baseline)
                    if not a or not b or not a["operator_sample_valid"] or not b["operator_sample_valid"]:
                        excluded+=1
                        continue
                    delta=(b["selected_score_ms"]-a["selected_score_ms"])/max(abs(b["selected_score_ms"]),1e-12)
                    seed_deltas[a["public_seed"]].append(delta)
                    if math.isclose(a["selected_score_ms"],b["selected_score_ms"],rel_tol=1e-12,abs_tol=1e-9):
                        ties+=1
                    elif a["selected_score_ms"]<b["selected_score_ms"]:
                        wins+=1
                    else:
                        losses+=1
                values=[statistics.fmean(batch) for _,batch in sorted(seed_deltas.items())]
                output.append(dict(group=group,proposed_operator=reference[group],baseline=baseline,
                    budget_kind=kind,budget_value=value,paired_wins=wins,paired_ties=ties,paired_losses=losses,
                    invalid_or_unmatched_cases=excluded,seed_blocks=len(values),
                    seed_mean_relative_differences=values,
                    mean_relative_difference=statistics.fmean(values) if values else None,
                    interpretation="positive favours named proposed operator; fixed-parent best-paid-score endpoint only",
                    inference="descriptive development contrast; no confirmatory significance designation"))
    return output


def run_attribution_study(output, plan, *, objective=None, objective_label=NATIVE_OBJECTIVE,
        source_manifest=None, progress=None):
    """Execute a newly frozen plan once; partial failures remain visible."""
    if plan.get("objective_label") != objective_label:
        raise ValueError("supplied objective label differs from frozen attribution plan")
    if objective_label == NATIVE_OBJECTIVE and objective not in (None,selection.forecast):
        raise ValueError("custom objective cannot be labelled unchanged Stage 4 forecast")
    output=Path(output)
    output.mkdir(parents=True,exist_ok=False)
    (output/"plan.json").write_bytes(canonical(plan)+b"\n")
    if source_manifest is not None:
        (output/"source_manifest.json").write_bytes(canonical(source_manifest)+b"\n")
    started=time.time()
    endpoints=[]
    try:
        with (output/"traces.jsonl").open("w") as stream:
            for case in plan["cases"]:
                for regime in plan["regimes"]:
                    arms=[(group,operator) for group,operators in GROUPS.items() for operator in operators]
                    random.Random(_seed("attribution_execution_order",case["case_id"],regime)).shuffle(arms)
                    for group,operator in arms:
                        limit=regime["value"] if regime["kind"]=="evaluations" else plan["cpu_paid_ceiling"]
                        cpu_start,wall_start=time.process_time(),time.perf_counter()
                        result=run_operator_pair(case["snapshot"],Configuration.from_dict(case["active"]),
                            case["policy"],case["parent_context"],case["context_seed"],operator,
                            budget_kind=regime["kind"],paid_budget=limit,
                            cpu_limit_ms=regime["value"] if regime["kind"]=="cpu" else None,objective=objective)
                        external_cpu=1000*(time.process_time()-cpu_start)
                        external_wall=1000*(time.perf_counter()-wall_start)
                        key=dict(case_id=case["case_id"],public_seed=case["public_seed"],profile=case["profile"],
                            group=group,operator=operator,budget_kind=regime["kind"],budget_value=regime["value"])
                        stream.write(json.dumps(dict(**key,result=result),sort_keys=True,allow_nan=False)+"\n")
                        stream.flush()
                        row={name:result[name] for name in ("evaluations","offspring_calls","operator_sample_valid",
                            "selected_score_ms","initial_best_parent_score_ms","best_gain_over_initial_parents_ms",
                            "mean_signed_recipient_gain_ms","mean_positive_recipient_gain_ms","successful_offspring",
                            "offspring_success_fraction","duplicate_calls","cpu_boundary_stop","paid_ceiling_reached",
                            "opportunity_ceiling_reached","objective_cpu_ms")}
                        endpoints.append(dict(**key,**row,external_cpu_ms=external_cpu,external_wall_ms=external_wall,
                            cpu_overshoot_ms=max(0,external_cpu-regime["value"]) if regime["kind"]=="cpu" else 0))
                    if progress:
                        progress(len(endpoints),plan["invocation_count"],case["case_id"],regime)
        if len(endpoints)!=plan["invocation_count"]:
            raise RuntimeError("attribution invocation count differs from frozen plan")
        (output/"endpoints.json").write_bytes(canonical(endpoints)+b"\n")
        summary=dict(scope=plan["scope"],paired_contrasts=_paired_summary(endpoints),
            invalid_operator_sample_arms=sum(not row["operator_sample_valid"] for row in endpoints),
            total_paid_calls=sum(row["evaluations"] for row in endpoints),
            total_offspring_calls=sum(row["offspring_calls"] for row in endpoints),
            invocation_count=len(endpoints),claim="conditional operators only; no complete optimizer/service claim")
        (output/"summary.json").write_bytes(canonical(summary)+b"\n")
        receipt=dict(completed=True,scope=plan["scope"],objective_label=objective_label,plan_hash=digest(plan),
            invocations=len(endpoints),elapsed_seconds=time.time()-started,
            artifacts={path.name:hashlib.sha256(path.read_bytes()).hexdigest()
                for path in output.iterdir() if path.is_file()},source_manifest=source_manifest)
        (output/"receipt.json").write_bytes(canonical(receipt)+b"\n")
        return receipt
    except BaseException as exc:
        (output/"failure.json").write_bytes(canonical(dict(completed=False,completed_invocations=len(endpoints),
            error=type(exc).__name__,message=str(exc),elapsed_seconds=time.time()-started))+b"\n")
        raise
