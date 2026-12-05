"""Fresh, source-pinned comparison using the frozen Stage 5 study machinery.

This evaluates the unchanged Stage 4 scalar forecast, not delivered consensus
service.  New direct-set controls share paid setup with the new Babirusa;
retained old population adaptations have explicitly different initialization
and, for PSO/GWO/HBA/SSA, a continuous-key latent representation.
"""
from __future__ import annotations

from copy import deepcopy
import hashlib
import json
import math
from pathlib import Path
from time import perf_counter, process_time

from abobft.common import Configuration, ProtocolRejected, canonical, digest
from abobft.stage4 import selection
from abobft.stage5 import benchmarks, search as previous
from . import search as revised


PUBLIC_SEEDS = tuple(range(2026111501, 2026111513))
METHODS = ("babirusa", "no_donation", "random_donation", "local", "greedy", "retain", "ga",
    "babirusa_v1", "ga_v1", "pso", "gwo", "hba", "ssa")
OLD_METHODS = {"babirusa_v1": "babirusa", "ga_v1": "ga", **{m:m for m in ("pso", "gwo", "hba", "ssa")}}


def study_plan(*, seeds=PUBLIC_SEEDS, profiles=None, methods=METHODS, budgets=benchmarks.BUDGETS):
    seeds, methods = tuple(seeds), tuple(methods)
    if not seeds or any(type(seed) is not int or seed not in PUBLIC_SEEDS for seed in seeds):
        raise ValueError("only the fresh predeclared Stage 5c public seeds are admitted")
    if not methods or len(set(methods)) != len(methods) or any(m not in METHODS for m in methods):
        raise ValueError("unknown or repeated Stage 5c method")
    # Reuse the frozen public fixture, budget validation and inferential design.
    plan = benchmarks.study_plan(seeds=seeds, profiles=profiles, methods=("babirusa",), budgets=budgets)
    plan.update(schema="abobft_stage5c_search_plan_v1", methods=list(methods),
        invocation_count=len(plan["cases"])*len(methods)*len(plan["budgets"]),
        search_version="new paid family-block relinking and directed first-improvement honing",
        plan_before_outcomes=True, source_contract="import-specific copied closure; unrelated concurrent Stage 5c service files excluded",
        initialization="new direct-set arms share incumbent/greedy setup; old arms retain their frozen initialization",
        nonsearch_accounting="one separately counted retention forecast, plus one report forecast if a paid endpoint exists; both consume measured CPU",
        empty_paid_prefix="no assessed search endpoint; explicit retention fallback only for frozen benchmark summary compatibility",
        hypothesis="fresh development comparison; improvements, ties and losses all retained; no guaranteed winner",
        stage5c_methods=list(revised.METHODS), prior_method_mapping=dict(OLD_METHODS),
        prior_baseline_parameters=deepcopy(previous.BASELINE_PARAMETERS),
        prior_primary_source_links=deepcopy(previous.PRIMARY_SOURCES))
    plan["limitations"].extend([
        "New direct-set arms share greedy setup; old population arms do not, so mixed-version contrasts cannot isolate a single operator",
        "Whole-search ablations evolve different parents; they are not matched-parent causal microtrials",
        "New genetic comparator is an ordinary direct-set adaptation, not a reproduction of a published genetic PBFT protocol",
        "Zero paid CPU prefixes retain an explicitly labelled fallback; no unpaid score is claimed as search success"])
    return plan


def validate_plan(plan):
    expected = study_plan(seeds=plan["public_seeds"], profiles=plan["profiles"], methods=plan["methods"], budgets=plan["budgets"])
    if canonical(plan) != canonical(expected):
        raise ValueError("loaded plan differs from the declared fixtures, methods or accounting")


def run_search(snapshot, active, policy, seed, method="babirusa", *, budget_kind="evaluations", cpu_limit_ms=None):
    """Adapt the new API without giving it free initialization or report work."""
    cpu_start, wall_start = process_time(), perf_counter()
    if method not in METHODS or type(seed) is not int:
        raise ProtocolRejected("unknown Stage 5c study arm or seed")
    if budget_kind not in ("evaluations", "cpu"):
        raise ProtocolRejected("invalid search budget kind")
    if budget_kind == "cpu":
        if type(cpu_limit_ms) not in (int, float) or not math.isfinite(cpu_limit_ms) or cpu_limit_ms <= 0:
            raise ProtocolRejected("positive finite CPU target required")
    elif cpu_limit_ms is not None:
        raise ProtocolRejected("CPU target requires CPU budget mode")
    if method in OLD_METHODS:
        result = previous.run_search(snapshot, active, policy, seed, OLD_METHODS[method],
            budget_kind=budget_kind, cpu_limit_ms=cpu_limit_ms)
        result["source_method"] = OLD_METHODS[method]
        result["method"] = method
        result["search_implementation"] = "frozen_stage5_adaptation"
    else:
        rows, p = selection._inputs(snapshot, active, policy)
        baseline = selection.forecast(snapshot, active, active.members, active.leader, p)
        original = active.members, active.leader
        objective_calls = []
        def objective(members, leader):
            value = selection.forecast(snapshot, active, members, leader, p,
                switching=(members, leader) != original)
            objective_calls.append(value)
            return value["score_ms"]
        remaining_cpu = None if cpu_limit_ms is None else max(1e-12,
            cpu_limit_ms-1000*(process_time()-cpu_start))
        result = revised.optimize(objective, rows, active, budget=p["budget"], seed=seed,
            method=method, domain_cap=p["domain_cap"], family_count=p["family_count"],
            cpu_limit_ms=remaining_cpu)
        if len(objective_calls) != result["evaluations"] or any(not r["objective_ok"] for r in result["evaluation_log"]):
            raise ProtocolRejected("unchanged forecast did not yield exactly one finite value per paid call")
        for row, value in zip(result["evaluation_log"], objective_calls):
            row["forecast"] = value
        # Preserve the native passive/empty endpoint before adapting the frozen
        # benchmark's historical requirement of a hypothetical configuration.
        result["stage5c_native_endpoint"] = dict(candidate=result["candidate"],
            selected_score=result["selected_score"], selected_call_id=result["selected_call_id"])
        result["stage5c_inner_cpu_limit_ms"] = remaining_cpu
        if result["selected"] is not None:
            members, leader = tuple(result["members"]), result["leader"]
            result["candidate"] = Configuration(active.chain, active.epoch+1, members, leader, active.digest).to_dict()
            complete = selection.forecast(snapshot, active, members, leader, p, switching=(members, leader) != original)
            report_calls = 1
        else:
            complete, report_calls = dict(baseline), 0
            result["selected_score"] = baseline["score_ms"]
        result.update(baseline_score=baseline["score_ms"], retain_forecast=baseline, forecast=complete,
            paid_objective_cpu_ms=result["objective_cpu_ms"],
            native_forecast_accounting=dict(paid_candidate_calls=len(objective_calls), retention_assessments=1,
                report_assessments=report_calls, total_calls=len(objective_calls)+1+report_calls),
            search_implementation="stage5c_paid_family_block_relinking_and_directed_honing",
            source_method=method, representation=previous.COMMON_REPRESENTATION,
            latent_representation="direct set-and-leader", hypothetical_candidate_for_benchmark_only=True,
            empty_prefix_retention_fallback=result["evaluations"] == 0,
            primary_source_links=[],
            algorithm_adaptation="new development composition of conventional block relinking, feasible descent and independent reseeding; not a new consensus proof")
    result["budget_kind"], result["cpu_limit_ms"] = budget_kind, cpu_limit_ms
    result["nonsearch_forecast_calls"] = result["native_forecast_accounting"]["total_calls"]-result["evaluations"]
    result["representation_limit"] = "same feasible evaluated phenotype; latent spaces and old/new initialization differ explicitly"
    result["cpu_bound_scope"] = "cooperative pre-objective boundary; setup, in-flight call and reporting overruns retained"
    result["paid_duplicates_retained"] = True
    canonical(result)
    cpu = 1000*(process_time()-cpu_start)
    result["native_internal_cpu_ms"] = result["cpu_ms"]
    result["cpu_ms"], result["wall_ms"] = cpu, 1000*(perf_counter()-wall_start)
    result["cpu_overshoot_ms"] = max(0.0, cpu-cpu_limit_ms) if cpu_limit_ms is not None else 0.0
    # Arithmetic charging only; no hidden final forecast/objective call.
    if result["candidate"] is not None:
        previous._charge_cpu(result["forecast"], snapshot, policy, cpu)
    return result


def audit_result(result, case):
    """Replay native structural attribution after restoring its passive API."""
    if result["method"] in OLD_METHODS:
        return dict(valid=True, implementation="frozen_stage5", structural_scope="frozen benchmark recomputes each paid score and common feasibility")
    native = dict(result, **result["stage5c_native_endpoint"])
    return revised.audit_trace(native, case["snapshot"]["nodes"], Configuration.from_dict(case["active"]),
        domain_cap=case["policy"]["domain_cap"])


def run_study(output, plan, *, source_manifest=None, progress=None):
    """Reuse the frozen runner, retain all raw traces, then audit new ancestry."""
    validate_plan(plan)
    output = Path(output)
    receipt = benchmarks.run_study(output, plan, search=run_search, source_manifest=source_manifest, progress=progress)
    cases = {c["case_id"]:c for c in plan["cases"]}
    counts = dict(invocations=0, revised_structural_audits=0, paid_calls=0,
        actual_donated_gene_calls=0, duplicate_calls=0, zero_paid_prefixes=0)
    with (output/"traces.jsonl").open() as stream:
        for line in stream:
            trace = json.loads(line)
            result = trace["result"]
            audit = audit_result(result, cases[trace["case_id"]])
            counts["invocations"] += 1
            counts["paid_calls"] += result["evaluations"]
            counts["zero_paid_prefixes"] += result["evaluations"] == 0
            if result["method"] not in OLD_METHODS:
                counts["revised_structural_audits"] += 1
                counts["actual_donated_gene_calls"] += audit["actual_donated_gene_calls"]
                counts["duplicate_calls"] += audit["duplicate_calls"]
    audit = dict(valid=True, **counts, score_scope="frozen runner independently recomputed every paid forecast before oracle enumeration",
        ancestry_scope="new search structural replay after all measured searches; no objective or timing authentication",
        source_manifest=source_manifest)
    (output/"stage5c_structural_audit.json").write_bytes(canonical(audit)+b"\n")
    outer = dict(completed=True, frozen_runner_receipt=receipt, structural_audit=audit,
        artifacts={p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in output.iterdir() if p.is_file()})
    (output/"stage5c_receipt.json").write_bytes(canonical(outer)+b"\n")
    return outer
