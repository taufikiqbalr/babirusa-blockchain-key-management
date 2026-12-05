"""Predeclared common-snapshot search study, separate from delivered service.

Synthetic telemetry here is visible input, not a fault oracle or measured IoT
trace. The objective is the frozen Stage 4 engineering forecast; no landscape
term is added to favour a search operator. Small references are enumerated only
by the audit after each method has completed, never supplied to a search.
"""
from __future__ import annotations

from collections import defaultdict
from copy import deepcopy
import csv
import hashlib
import itertools
import json
import math
from pathlib import Path
import platform
import random
import statistics
import sys
import time

from abobft.common import Configuration, ProtocolRejected, canonical, digest
from abobft.stage4.selection import DEFAULT_POLICY, forecast


METHODS = ("retain", "greedy", "local", "ga", "pso", "gwo", "hba", "ssa",
           "babirusa", "babirusa_no_family", "babirusa_no_scouts",
           "babirusa_no_tusk", "babirusa_no_relocation", "babirusa_fixed_schedule")
PUBLIC_SEEDS = tuple(range(2026110101, 2026110113))
PROFILES = (
    ("reference_degraded_8_n4", 8, 4, "degraded", "regional", True, 16),
    ("stable_16_n4", 16, 4, "stable", "regional", True, 8),
    ("degraded_16_n4", 16, 4, "degraded", "regional", True, 24),
    ("parent_bottleneck_16_n4", 16, 4, "heterogeneous", "regional", True, 32),
    ("parent_outage_16_n4", 16, 4, "heterogeneous", "regional", False, 16),
    ("root_idle_16_n4", 16, 4, "heterogeneous", None, True, 0),
    ("root_backlog_32_n7", 32, 7, "heterogeneous", None, True, 48),
    ("degraded_32_n7", 32, 7, "degraded", "regional", True, 24),
)
BUDGETS = (dict(kind="evaluations", value=40), dict(kind="evaluations", value=120),
           dict(kind="cpu", value=2.0), dict(kind="cpu", value=5.0))


def _derived_seed(*parts):
    return int.from_bytes(hashlib.sha256(canonical(list(parts))).digest()[:8], "big")


def make_case(profile, public_seed):
    """Construct one method-independent snapshot from a named public seed."""
    if profile not in {item[0] for item in PROFILES} or type(public_seed) is not int:
        raise ValueError("unknown profile or noninteger public seed")
    name, pool, size, condition, parent_chain, parent_available, backlog = next(
        item for item in PROFILES if item[0] == profile)
    rng = random.Random(_derived_seed("public_snapshot", name, public_seed))
    ids = [f"n{i:03d}" for i in range(pool)]
    active = Configuration("benchmark", 0, tuple(ids[:size]), ids[0])
    nodes = []
    for i, identity in enumerate(ids):
        if condition == "stable":
            rtt = rng.uniform(8, 12)
            failure = rng.uniform(0, 0.015)
        elif condition == "degraded" and i < size:
            rtt = rng.uniform(45, 95)
            failure = rng.uniform(0.05, 0.25)
        else:
            rtt = rng.uniform(5, 65)
            failure = rng.uniform(0, 0.12)
        nodes.append(dict(node=identity, domain=i % size, available=True,
                          rtt_ms=rtt, failure_rate=failure, observations=16))
    # All public reference states remain feasible. Other profiles include a
    # completed unsuccessful probe for one current member, not hidden honesty.
    if condition == "heterogeneous" and backlog and parent_chain is not None:
        nodes[size-1]["available"] = False
        nodes[size-1]["failure_rate"] = max(nodes[size-1]["failure_rate"], .25)
    ages = [rng.uniform(0, 1500) for _ in range(backlog)]
    parent_rtt = rng.uniform(350, 650) if "bottleneck" in name else rng.uniform(12, 45)
    snapshot = dict(chain=active.chain, observed_at_ms=100000.0,
        nodes=nodes, parent=dict(chain=parent_chain, available=parent_available,
            rtt_ms=0.0 if parent_chain is None else parent_rtt,
            pending_originals=0 if parent_chain is None else (96 if "bottleneck" in name else 16)),
        pending_originals=backlog, pending_ages_ms=ages, oldest_age_ms=max(ages, default=0),
        offered_operations=backlog+64, state_bytes=8192+backlog*768,
        ledger_available=True, pending_originals_known=True,
        telemetry_source="synthetic_public_completed_probe_snapshot_not_measured_service")
    policy = dict(DEFAULT_POLICY, domain_cap=1, minimum_residence_ms=0,
                  elapsed_since_activation_ms=10000, min_gain_ms=1,
                  min_relative_gain=.01)
    return dict(case_id=f"{name}_{public_seed}", profile=name, public_seed=public_seed,
                snapshot=snapshot, snapshot_hash=digest(snapshot),
                active=active.to_dict(), policy=policy,
                optimizer_seed=_derived_seed("optimizer", name, public_seed),
                pool_size=pool, committee_size=size)


def study_plan(*, seeds=PUBLIC_SEEDS, profiles=None, methods=METHODS, budgets=BUDGETS):
    profiles = tuple(item[0] for item in PROFILES) if profiles is None else tuple(profiles)
    seeds, methods = tuple(seeds), tuple(methods)
    if not seeds or len(set(seeds)) != len(seeds) or any(type(seed) is not int for seed in seeds):
        raise ValueError("study seeds must be distinct integers")
    if not methods or len(set(methods)) != len(methods) or any(method not in METHODS for method in methods):
        raise ValueError("unknown or duplicate study method")
    if not profiles or len(set(profiles)) != len(profiles):
        raise ValueError("study profiles must be distinct")
    conditions = []
    for budget in budgets:
        if (not isinstance(budget, dict) or budget.get("kind") not in ("evaluations", "cpu")
                or type(budget.get("value")) not in (int, float)
                or not math.isfinite(budget["value"]) or budget["value"] <= 0
                or budget["kind"] == "evaluations" and type(budget["value"]) is not int):
            raise ValueError("invalid study budget condition")
        conditions.append(dict(budget))
    if len({(item["kind"], item["value"]) for item in conditions}) != len(conditions):
        raise ValueError("duplicate study budget condition")
    cases = [make_case(profile, seed) for profile in profiles for seed in seeds]
    return dict(schema="abobft_stage5_search_plan_v1", scope="development_search_comparison_not_service_or_confirmation",
        public_seeds=list(seeds), profiles=list(profiles), methods=list(methods), budgets=conditions,
        cases=cases, invocation_count=len(cases)*len(methods)*len(conditions),
        cpu_candidate_ceiling=10000,
        case_order="public seed then predeclared profile; randomized method order independently for each block",
        timing="isolated sequential invocations; actual process CPU, cooperative completed-objective boundaries; overruns retained",
        objective="unchanged Stage 4 PBFT-inspired forecast; includes committee switching, excludes search CPU in paid candidate scores",
        comparison_unit="public-seed block; all profiles averaged within seed for paired inference",
        paired_confidence_interval="percentile bootstrap of seed-block mean relative differences; 2000 resamples; independent deterministic reporting RNG",
        forecast_is_not_service=True,
        oracle="post-search exact reference only for reference_degraded_8_n4; 64 feasible committee/leader states; never optimizer input",
        cpu_budgets_predeclared_without_outcome_calibration=True,
        limitations=["Synthetic snapshots, not measured mobility or Byzantine identities",
            "Objective is mostly separable; inexpensive greedy/local search can legitimately dominate",
            "Equal CPU execution is host-sensitive and cooperative, not a hard preemption guarantee",
            "Random-key population methods share canonical decoded decisions but not Babirusa's latent representation",
            "Ablation removals change later RNG trajectories; paired inputs and seeds do not imply common random numbers",
            "No throughput, finality, security, or deployment superiority follows from this search study"])


def enumerate_reference(case):
    """Offline feasible oracle, deliberately rejects a large search space."""
    if case["profile"] != "reference_degraded_8_n4":
        return None
    snapshot, active = case["snapshot"], Configuration.from_dict(case["active"])
    if len(snapshot["nodes"]) != 8 or len(active.members) != 4 or case["policy"]["domain_cap"] != 1:
        raise ValueError("reference enumeration requires the predeclared small case")
    rows = {row["node"]: row for row in snapshot["nodes"]}
    states = []
    for members in itertools.combinations(sorted(rows), 4):
        if any(not rows[node]["available"] for node in members):
            continue
        if len({rows[node]["domain"] for node in members}) != 4:
            continue
        for leader in members:
            switching = members != active.members or leader != active.leader
            value = forecast(snapshot, active, members, leader, case["policy"], switching=switching)
            states.append(dict(members=list(members), leader=leader, score_ms=value["score_ms"]))
    if len(states) != 64:
        raise ValueError("predeclared exact reference must contain 64 feasible states")
    best = min(states, key=lambda item: (item["score_ms"], item["members"], item["leader"]))
    return dict(state_count=len(states), optimum=best, states=states,
                access="offline after all searches; never supplied to any optimizer")


def _validate_trace(result, case, method, ceiling):
    """Recompute paid scores without changing the measured invocation CPU."""
    active = Configuration.from_dict(case["active"])
    trace = result["evaluation_log"]
    if result["evaluations"] != len(trace) or len(trace) > ceiling:
        raise ValueError("optimizer paid-count or ceiling violation")
    rows = {row["node"]: row for row in case["snapshot"]["nodes"]}
    for i, row in enumerate(trace):
        if row["call_id"] != i or any(parent >= i or parent < 0 for parent in row.get("parent_call_ids", [])):
            raise ValueError("paid trace order or parent provenance violation")
        members, leader = tuple(row["members"]), row["leader"]
        if (members != tuple(sorted(set(members))) or len(members) != len(active.members)
                or leader not in members or any(node not in rows or not rows[node]["available"] for node in members)
                or len({rows[node]["domain"] for node in members}) != len(members)):
            raise ValueError("paid committee is not feasible")
        score = forecast(case["snapshot"], active, members, leader, case["policy"],
                         switching=members != active.members or leader != active.leader)["score_ms"]
        if not math.isclose(score, row["score_ms"], abs_tol=1e-8, rel_tol=1e-12):
            raise ValueError("paid score differs from common frozen forecast")
    if trace and not math.isclose(min(row["score_ms"] for row in trace), result["selected_score"], abs_tol=1e-8, rel_tol=1e-12):
        raise ValueError("selected candidate does not have the best completed paid score")
    if trace:
        candidate=result.get("candidate")
        selected=result.get("selected_call_id")
        if (type(selected) is not int or not 0<=selected<len(trace) or not isinstance(candidate,dict)
                or candidate.get("members")!=trace[selected]["members"]
                or candidate.get("leader")!=trace[selected]["leader"]
                or not math.isclose(trace[selected]["score_ms"],result["selected_score"],abs_tol=1e-8,rel_tol=1e-12)):
            raise ValueError("selected endpoint lacks matching paid candidate provenance")
    return len({(tuple(row["members"]), row["leader"]) for row in trace})


def _average_ranks(values):
    indexed = sorted(enumerate(values), key=lambda item: item[1])
    ranks = [0.0]*len(values)
    position = 0
    while position < len(indexed):
        end = position+1
        while end < len(indexed) and math.isclose(indexed[position][1], indexed[end][1], abs_tol=1e-9, rel_tol=1e-12):
            end += 1
        rank = (position+1+end)/2
        for index, _ in indexed[position:end]:
            ranks[index] = rank
        position = end
    return ranks


def _signflip_pvalue(values):
    # An exact paired sign-randomization test is finite for the twelve declared
    # seed blocks. It assumes exchangeability of paired signs under its null.
    if len(values) > 16:
        raise ValueError("exact sign-flip test is limited to 16 seed blocks")
    observed = abs(statistics.fmean(values))
    count, total = 0, 2**len(values)
    for signs in itertools.product((-1, 1), repeat=len(values)):
        if abs(statistics.fmean(sign*value for sign, value in zip(signs, values))) >= observed-1e-15:
            count += 1
    return count/total


def _bootstrap_mean_interval(values, seed, repetitions=2000):
    rng=random.Random(seed)
    means=sorted(statistics.fmean(rng.choice(values) for _ in values) for _ in range(repetitions))
    return [means[int(.025*(repetitions-1))],means[int(.975*(repetitions-1))]]


def summarize_rows(rows):
    """Descriptive endpoints plus seed-block paired inference, never a win filter."""
    groups, blocks = defaultdict(list), defaultdict(list)
    for row in rows:
        groups[(row["budget_kind"], row["budget_value"], row["method"])].append(row)
        blocks[(row["budget_kind"], row["budget_value"], row["case_id"])].append(row)
    for block in blocks.values():
        ranks = _average_ranks([row["selected_score_ms"] for row in block])
        best = min(row["selected_score_ms"] for row in block)
        for row, rank in zip(block, ranks):
            row["within_block_rank"] = rank
            row["best_observed_score_ms"] = best
            row["best_observed_relative_gap"] = (row["selected_score_ms"]-best)/max(abs(best), 1e-12)
    summaries = []
    for (kind, value, method), batch in groups.items():
        exact = [row["exact_relative_gap"] for row in batch if row["exact_relative_gap"] is not None]
        summaries.append(dict(budget_kind=kind, budget_value=value, method=method, rows=len(batch),
            mean_rank=statistics.fmean(row["within_block_rank"] for row in batch),
            mean_best_observed_relative_gap=statistics.fmean(row["best_observed_relative_gap"] for row in batch),
            median_cpu_ms=statistics.median(row["external_cpu_ms"] for row in batch),
            median_evaluations=statistics.median(row["evaluations"] for row in batch),
            mean_unique_fraction=statistics.fmean(row["unique_evaluations"]/max(1,row["evaluations"]) for row in batch),
            exact_reference_rows=len(exact), mean_exact_relative_gap=statistics.fmean(exact) if exact else None,
            cpu_overrun_rows=sum(row["cpu_overrun_ms"] > 0 for row in batch),
            median_cpu_overrun_ms=statistics.median(row["cpu_overrun_ms"] for row in batch),
            zero_paid_rows=sum(row["evaluations"] == 0 for row in batch)))
    pairs = []
    budget_keys = sorted({(row["budget_kind"],row["budget_value"]) for row in rows})
    for kind, value in budget_keys:
        lookup = {(row["case_id"],row["method"]):row for row in rows
                  if row["budget_kind"] == kind and row["budget_value"] == value}
        baselines = sorted({method for _,method in lookup if method != "babirusa"})
        family = []
        for baseline in baselines:
            seed_differences = defaultdict(list)
            wins, ties, losses = 0,0,0
            for (case_id, method), row in lookup.items():
                if method != "babirusa" or (case_id,baseline) not in lookup:
                    continue
                other = lookup[(case_id,baseline)]
                difference = (other["selected_score_ms"]-row["selected_score_ms"])/max(abs(other["selected_score_ms"]),1e-12)
                seed_differences[row["public_seed"]].append(difference)
                if math.isclose(row["selected_score_ms"],other["selected_score_ms"],abs_tol=1e-9,rel_tol=1e-12):
                    ties+=1
                elif difference > 0:
                    wins+=1
                else:
                    losses+=1
            if not seed_differences:
                continue
            differences = [statistics.fmean(values) for _,values in sorted(seed_differences.items())]
            pvalue = _signflip_pvalue(differences)
            item = dict(budget_kind=kind,budget_value=value,baseline=baseline,
                seed_blocks=len(differences),paired_case_wins=wins,paired_case_ties=ties,paired_case_losses=losses,
                mean_seed_block_relative_improvement=statistics.fmean(differences),
                bootstrap_95_interval=_bootstrap_mean_interval(differences,_derived_seed("reporting_bootstrap",kind,value,baseline)),
                seed_block_differences=differences,two_sided_exact_signflip_p=pvalue,
                test_scope="paired synthetic forecast score; profiles averaged within public seed; positive means Babirusa lower",
                exchangeability_assumption="paired seed-block signs exchangeable under null")
            family.append(item)
        running = 0
        for position,item in enumerate(sorted(family,key=lambda item:item["two_sided_exact_signflip_p"])):
            running = max(running,min(1.0,(len(family)-position)*item["two_sided_exact_signflip_p"]))
            item["holm_adjusted_p_within_budget_family"] = running
        pairs.extend(family)
    profile_groups=defaultdict(list)
    for row in rows:
        # Synthetic tests using minimal endpoint rows need not carry a profile.
        profile_groups[(row.get("profile","unspecified"),row["budget_kind"],row["budget_value"],row["method"])].append(row)
    profile_summaries=[]
    for (profile,kind,value,method),batch in profile_groups.items():
        profile_summaries.append(dict(profile=profile,budget_kind=kind,budget_value=value,method=method,
            rows=len(batch),mean_rank=statistics.fmean(row["within_block_rank"] for row in batch),
            mean_best_observed_relative_gap=statistics.fmean(row["best_observed_relative_gap"] for row in batch),
            median_cpu_ms=statistics.median(row["external_cpu_ms"] for row in batch),
            median_evaluations=statistics.median(row["evaluations"] for row in batch)))
    return dict(scope="development telemetry forecast only; no delivered service result",
                summary=summaries,paired_babirusa_comparisons=pairs,
                profile_descriptive_summary=profile_summaries,
                inference="Exact two-sided seed-block sign-randomization, Holm across all Babirusa contrasts within budget; no confirmation designation")


def _csv(path, rows):
    if not rows:
        return
    fields = list(rows[0])
    with path.open("w",newline="",encoding="utf8") as stream:
        writer = csv.DictWriter(stream,fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def run_study(output, plan, *, search=None, source_manifest=None, progress=None):
    """Run once into a new directory. A failure leaves raw partial evidence."""
    if search is None:
        from .search import run_search
        search = run_search
    output = Path(output)
    output.mkdir(parents=True,exist_ok=False)
    (output/"plan.json").write_bytes(canonical(plan)+b"\n")
    if source_manifest is not None:
        (output/"source_manifest.json").write_bytes(canonical(source_manifest)+b"\n")
    started=time.time()
    rows=[]
    references={}
    cases=sorted(plan["cases"],key=lambda item:(item["public_seed"],plan["profiles"].index(item["profile"])))
    try:
        with (output/"traces.jsonl").open("w",encoding="utf8") as raw:
            for case in cases:
                for budget in plan["budgets"]:
                    methods=list(plan["methods"])
                    random.Random(_derived_seed("execution_order",case["case_id"],budget)).shuffle(methods)
                    for method in methods:
                        policy=deepcopy(case["policy"])
                        policy["budget"]=budget["value"] if budget["kind"]=="evaluations" else plan["cpu_candidate_ceiling"]
                        cpu_start,wall_start=time.process_time(),time.perf_counter()
                        result=search(deepcopy(case["snapshot"]),Configuration.from_dict(case["active"]),policy,
                            case["optimizer_seed"],method,budget_kind=budget["kind"],
                            cpu_limit_ms=budget["value"] if budget["kind"]=="cpu" else None)
                        external_cpu=1000*(time.process_time()-cpu_start)
                        external_wall=1000*(time.perf_counter()-wall_start)
                        unique=_validate_trace(result,case,method,policy["budget"])
                        candidate=result.get("candidate")
                        selected=Configuration.from_dict(candidate) if candidate is not None else Configuration.from_dict(case["active"])
                        active=Configuration.from_dict(case["active"])
                        external_charged=forecast(case["snapshot"],active,selected.members,selected.leader,policy,
                            switching=selected.members!=active.members or selected.leader!=active.leader,
                            search_cpu_ms=external_cpu)["score_ms"]
                        key=dict(case_id=case["case_id"],profile=case["profile"],public_seed=case["public_seed"],
                            snapshot_hash=case["snapshot_hash"],method=method,budget_kind=budget["kind"],budget_value=budget["value"])
                        raw.write(json.dumps(dict(**key,result=result),sort_keys=True,allow_nan=False)+"\n")
                        raw.flush()
                        row=dict(**key,pool_size=case["pool_size"],committee_size=case["committee_size"],
                            selected_score_ms=result["selected_score"],retained_score_ms=result["baseline_score"],
                            charged_forecast_ms=result["forecast"]["score_ms"],
                            externally_charged_forecast_ms=external_charged,
                            evaluations=result["evaluations"],unique_evaluations=unique,
                            external_cpu_ms=external_cpu,external_wall_ms=external_wall,
                            inner_cpu_ms=result["cpu_ms"],
                            cpu_overrun_ms=max(0,external_cpu-budget["value"]) if budget["kind"]=="cpu" else 0,
                            exact_optimum_ms=None,exact_relative_gap=None,
                            selected_candidate=None if result["candidate"] is None else digest(result["candidate"]),
                            forecast_not_measured_service=True)
                        rows.append(row)
                    if progress:
                        progress(len(rows),plan["invocation_count"],case["case_id"],budget)
        # Oracle is computed only after every optimizer endpoint is frozen in
        # raw traces. Searches receive only the public snapshot and policy.
        for case in cases:
            reference=enumerate_reference(case)
            if reference is not None:
                references[case["case_id"]]=reference
        for row in rows:
            if row["case_id"] in references:
                optimum=references[row["case_id"]]["optimum"]["score_ms"]
                row["exact_optimum_ms"]=optimum
                gap=(row["selected_score_ms"]-optimum)/max(abs(optimum),1e-12)
                if gap < -1e-10:
                    raise ValueError("search endpoint beat exactly enumerated feasible oracle")
                row["exact_relative_gap"]=max(0,gap)
        if len(rows)!=plan["invocation_count"]:
            raise ValueError("completed matrix differs from predeclared invocation count")
        summary=summarize_rows(rows)
        _csv(output/"endpoints.csv",rows)
        (output/"summary.json").write_bytes(canonical(summary)+b"\n")
        (output/"offline_references.json").write_bytes(canonical(references)+b"\n")
        receipt=dict(completed=True,scope=plan["scope"],plan_hash=digest(plan),
            invocations=len(rows),raw_trace_rows=len(rows),
            offline_reference_blocks=len(references),offline_reference_states=sum(item["state_count"] for item in references.values()),
            elapsed_seconds=time.time()-started,python=sys.version,platform=platform.platform(),
            source_manifest=source_manifest,
            artifacts={path.name:hashlib.sha256(path.read_bytes()).hexdigest() for path in output.iterdir() if path.is_file()})
        (output/"receipt.json").write_bytes(canonical(receipt)+b"\n")
        return receipt
    except BaseException as exc:
        (output/"failure.json").write_bytes(canonical(dict(completed=False,completed_invocations=len(rows),
            error=type(exc).__name__,message=str(exc),elapsed_seconds=time.time()-started))+b"\n")
        raise
