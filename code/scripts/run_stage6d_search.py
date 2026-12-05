#!/usr/bin/env python3
"""Source-pinned, predeclared optimizer study; forecasts are not service data.

The validation input design can be frozen before development outcomes.  Each
execution snapshots its actual sources separately, so a development revision
cannot silently inherit a previous implementation's validation designation.
"""
from __future__ import annotations

import argparse
from collections import Counter
from copy import deepcopy
import csv
import hashlib
import itertools
import json
import math
from pathlib import Path
import platform
import random
import shutil
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from abobft.common import Configuration, canonical, digest
from abobft.stage4 import selection
from abobft.stage5 import benchmarks, search as population

DEVELOPMENT_SEEDS = tuple(range(2026134101, 2026134105))
VALIDATION_SEEDS = tuple(range(2026135001, 2026135013))
PROFILES = tuple(p[0] for p in benchmarks.PROFILES) + ("reference_degraded_16_n4",)
METHODS = ("babirusa", "no_donation", "random_donation", "babirusa_v1", "local",
    "multi_start_local", "greedy", "ga", "retain", "pso", "gwo", "hba", "ssa")
NATURE = frozenset(("pso", "gwo", "hba", "ssa"))
COUNT_BUDGETS = (dict(kind="evaluations", value=40), dict(kind="evaluations", value=120))
CPU_BUDGETS = (dict(kind="cpu", value=2.0), dict(kind="cpu", value=5.0))


def sha(path):
    value = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            value.update(block)
    return value.hexdigest()


def write_json(path, value):
    Path(path).write_bytes(canonical(value) + b"\n")


def make_case(profile, seed):
    source = "degraded_16_n4" if profile == "reference_degraded_16_n4" else profile
    generator_seed = benchmarks._derived_seed("stage6d_supplemental_reference", seed) if profile == "reference_degraded_16_n4" else seed
    case = benchmarks.make_case(source, generator_seed)
    case["public_seed"] = seed
    case["profile"], case["case_id"] = profile, f"{profile}_{seed}"
    # The extra reference uses an existing realistic fixture without modifying
    # a single objective coefficient, node observation or failure rate.
    return case


def study_plan(split):
    if split not in ("development", "validation"):
        raise ValueError("unknown study split")
    seeds = DEVELOPMENT_SEEDS if split == "development" else VALIDATION_SEEDS
    budgets = COUNT_BUDGETS if split == "development" else COUNT_BUDGETS + CPU_BUDGETS
    return dict(schema="abobft_stage6d_search_plan_v1", split=split,
        scope="synthetic forecast validation, not hierarchical service or a validated cost model",
        public_seeds=list(seeds), profiles=list(PROFILES), methods=list(METHODS),
        primary_profiles=list(PROFILES[:-1]), supplemental_profiles=[PROFILES[-1]],
        budgets=deepcopy(list(budgets)), cpu_candidate_ceiling=10000,
        cases=[make_case(profile, seed) for seed in seeds for profile in PROFILES],
        invocation_count=len(seeds) * len(PROFILES) * len(METHODS) * len(budgets),
        primary_objective="unchanged Stage4 PBFT-inspired engineering forecast; no biological bonus or tailored trap term",
        paid_accounting="all objective calls including repeats; one additional retention and at most one report assessment, charged to external invocation CPU",
        cpu_scope="whole sequential wrapper invocation through canonical result construction; cooperative pre-objective stop, overruns retained",
        initialization="direct-set methods share paid incumbent/greedy setup; old random-key methods retain their frozen initialization",
        inference="profiles averaged within each public seed; exact two-sided seed-block sign-flip; Holm over all 12 planned comparator slots within each budget",
        missing_endpoint="no zero fill or unpaid retention fallback; any missing planned endpoint closes that comparator's inferential test",
        exact_reference="64-state and 1024-state references enumerated only after all measured searches; never given to an optimizer",
        order="seed/profile/budget blocks, independently seeded permutation of all methods per block",
        no_score_memoization=True, no_caching_or_MARL=True,
        design_before_development_outcomes=True,
        limitations=["Synthetic observed telemetry, no measured mobility trace or Byzantine oracle",
            "Mostly separable uncalibrated forecast; optimizer score is not delivered service",
            "Nature methods have different latent representations and initialization; these comparisons do not isolate one operator",
            "Whole-search ablations alter trajectories; they are not matched-parent causal experiments",
            "CPU targets are cooperative and host-sensitive rather than strict deadlines",
            "The added 16-node reference uses an independently seeded existing degraded generator; it is supplemental and excluded from primary profile averages",
            "Validation is fresh-seed validation of these frozen synthetic fixtures, not external replication or proof of superiority"])


def validate_plan(plan):
    if canonical(plan) != canonical(study_plan(plan.get("split"))):
        raise ValueError("loaded plan differs from predeclared seeds, methods, fixtures or accounting")


def source_manifest():
    paths = sorted([p for base in ("src", "tests", "scripts")
        for p in (ROOT / base).rglob("*.py")] + [ROOT / "pyproject.toml"])
    return {str(p.relative_to(ROOT)): sha(p) for p in paths}


def copy_sources(output, manifest):
    for name, expected in manifest.items():
        source, target = ROOT / name, output / "source" / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, target)
        if sha(target) != expected or sha(source) != expected:
            raise ValueError("source changed while freezing: " + name)


def run_method(case, method, budget):
    """Do not charge audit/oracle work as optimizer work or supply free scores."""
    from abobft.stage6d import search
    start = time.process_time()
    snapshot, active, policy = deepcopy(case["snapshot"]), Configuration.from_dict(case["active"]), deepcopy(case["policy"])
    policy["budget"] = budget["value"] if budget["kind"] == "evaluations" else 10000
    target = budget["value"] if budget["kind"] == "cpu" else None
    if method in NATURE:
        remaining = None if target is None else max(1e-12, target - 1000*(time.process_time()-start))
        result = population.run_search(snapshot, active, policy, case["optimizer_seed"], method,
            budget_kind=budget["kind"], cpu_limit_ms=remaining)
        result.setdefault("selected_call_id", None)
        result["representation"] = "random keys decoded to canonical set-and-leader"
        result["structural_audit"] = "common feasible phenotype and independent score replay only"
    else:
        rows, p = selection._inputs(snapshot, active, policy)
        retained = selection.forecast(snapshot, active, active.members, active.leader, p)
        original, calls = (active.members, active.leader), 0
        def objective(members, leader):
            nonlocal calls
            calls += 1
            return selection.forecast(snapshot, active, members, leader, p,
                switching=(members, leader) != original)["score_ms"]
        remaining = None if target is None else max(1e-12, target - 1000*(time.process_time()-start))
        result = search.optimize(objective, rows, active, budget=policy["budget"], seed=case["optimizer_seed"],
            method=method, domain_cap=p["domain_cap"], family_count=p["family_count"], cpu_limit_ms=remaining)
        if calls != result["evaluations"]:
            raise ValueError("paid objective accounting mismatch")
        report = None if result["selected_call_id"] is None else selection.forecast(snapshot, active,
            tuple(result["members"]), result["leader"], p,
            switching=(tuple(result["members"]), result["leader"]) != original)
        result["retain_forecast"], result["forecast"] = retained, report
        result["native_forecast_accounting"] = dict(paid_candidate_calls=calls,
            retention_assessments=1, report_assessments=int(report is not None),
            total_calls=calls+1+int(report is not None))
        result["representation"] = "direct canonical set-and-leader"
    canonical(result)
    return result


def audit_result(result, case, method, ceiling):
    from abobft.stage6d import search
    trace, active = result["evaluation_log"], Configuration.from_dict(case["active"])
    if len(trace) != result["evaluations"] or len(trace) > ceiling:
        raise ValueError("paid ceiling mismatch")
    seen = set()
    for index, row in enumerate(trace):
        members, leader = tuple(row["members"]), row["leader"]
        rows = {r["node"]: r for r in case["snapshot"]["nodes"]}
        if (row["call_id"] != index or not selection._feasible(members, leader, rows,
                len(active.members), case["policy"]["domain_cap"])):
            raise ValueError("invalid paid proposal")
        expected = selection.forecast(case["snapshot"], active, members, leader, case["policy"],
            switching=(members, leader) != (active.members, active.leader))["score_ms"]
        if not math.isclose(row["score_ms"], expected, abs_tol=1e-8, rel_tol=1e-12):
            raise ValueError("paid score differs from common frozen objective")
        seen.add((members, leader))
    selected = result.get("selected_call_id")
    if trace:
        best = min(range(len(trace)), key=lambda i: (trace[i]["score_ms"], i))
        if selected != best or not math.isclose(result["selected_score"], trace[best]["score_ms"], abs_tol=1e-8, rel_tol=1e-12):
            raise ValueError("selected endpoint is not the first best paid proposal")
        choice = tuple(trace[best]["members"]), trace[best]["leader"]
        if method in NATURE:
            candidate = result.get("candidate")
            if candidate is None or (tuple(candidate["members"]), candidate["leader"]) != choice:
                raise ValueError("candidate differs from the selected paid geometry")
        value = result["forecast"]
        expected = selection.forecast(case["snapshot"], active, *choice, case["policy"],
            switching=choice != (active.members, active.leader), search_cpu_ms=value["search_cpu_ms"])
        # The old adapter adds CPU by subtraction/addition while forecast()
        # constructs it directly; tolerate only ordinary scalar roundoff.
        if set(value) != set(expected) or any(
                not math.isclose(value[k], expected[k], abs_tol=1e-8, rel_tol=1e-12)
                if type(value[k]) in (int, float) and type(expected[k]) in (int, float)
                else value[k] != expected[k] for k in expected):
            raise ValueError("report forecast differs from selected paid geometry")
    elif selected is not None:
        raise ValueError("unpaid endpoint")
    if method not in NATURE:
        search.audit_trace(result, case["snapshot"]["nodes"], active,
            domain_cap=case["policy"]["domain_cap"])
    accounting = result["native_forecast_accounting"]
    report_calls = int(bool(trace))
    if accounting != dict(paid_candidate_calls=len(trace), retention_assessments=1,
            report_assessments=report_calls, total_calls=len(trace)+1+report_calls):
        raise ValueError("retention/report/paid objective accounting mismatch")
    return len(seen)


def reference(case):
    expected = {"reference_degraded_8_n4": 64, "reference_degraded_16_n4": 1024}.get(case["profile"])
    if expected is None:
        return None
    active, snapshot = Configuration.from_dict(case["active"]), case["snapshot"]
    rows, states = {r["node"]: r for r in snapshot["nodes"]}, []
    for members in itertools.combinations(sorted(rows), len(active.members)):
        for leader in members:
            if selection._feasible(members, leader, rows, len(active.members), case["policy"]["domain_cap"]):
                value = selection.forecast(snapshot, active, members, leader, case["policy"],
                    switching=(members, leader) != (active.members, active.leader))["score_ms"]
                states.append(dict(members=list(members), leader=leader, score_ms=value))
    if len(states) != expected:
        raise ValueError("exact reference state count changed")
    return dict(state_count=len(states), optimum=min(states, key=lambda r: r["score_ms"]), states=states,
        access="offline after every measured invocation; never supplied to an optimizer")


def run_study(output, plan, *, development_receipt=None):
    validate_plan(plan)
    # Import compilation/setup is outside every timed arm equally. The module
    # and all dependencies remain part of the copied source closure.
    from abobft.stage6d import search
    output = Path(output)
    if plan["split"] == "validation":
        if development_receipt is None:
            raise ValueError("validation requires a preserved development receipt")
        previous = json.loads(Path(development_receipt).read_text())
        if not previous.get("completed") or previous.get("split") != "development":
            raise ValueError("development receipt is not a completed development run")
        if previous.get("plan_digest") != digest(study_plan("development")):
            raise ValueError("development receipt has a different predeclared design")
        previous_dir = Path(development_receipt).parent
        for name, expected in previous["artifacts"].items():
            if sha(previous_dir / name) != expected:
                raise ValueError("preserved development artifact changed: " + name)
    output.mkdir(parents=True, exist_ok=False)
    manifest, started, endpoints = source_manifest(), time.time(), []
    copy_sources(output, manifest)
    write_json(output / "plan.json", plan)
    write_json(output / "source_manifest.json", manifest)
    try:
        with (output / "traces.jsonl").open("w") as stream:
            for case in plan["cases"]:
                for budget in plan["budgets"]:
                    methods = list(plan["methods"])
                    random.Random(benchmarks._derived_seed("stage6d_order", case["case_id"], budget)).shuffle(methods)
                    for method in methods:
                        cpu, wall = time.process_time(), time.perf_counter()
                        result = run_method(case, method, budget)
                        cpu_ms, wall_ms = 1000*(time.process_time()-cpu), 1000*(time.perf_counter()-wall)
                        selected = result.get("selected_call_id")
                        score = None if selected is None else result["evaluation_log"][selected]["score_ms"]
                        charged = deepcopy(result.get("forecast")) if selected is not None else None
                        if charged is not None:
                            population._charge_cpu(charged, case["snapshot"], case["policy"], cpu_ms)
                        row = dict(case_id=case["case_id"], profile=case["profile"], public_seed=case["public_seed"],
                            method=method, budget_kind=budget["kind"], budget_value=budget["value"],
                            assessed_endpoint=selected is not None, selected_score_ms=score,
                            charged_score_ms=None if charged is None else charged["score_ms"],
                            evaluations=result["evaluations"], external_cpu_ms=cpu_ms, external_wall_ms=wall_ms,
                            cpu_overrun_ms=max(0., cpu_ms-budget["value"]) if budget["kind"] == "cpu" else 0.,
                            forecast_calls=result["native_forecast_accounting"]["total_calls"],
                            representation=result["representation"], unique_evaluations=None,
                            exact_optimum_ms=None, exact_relative_gap=None)
                        stream.write(json.dumps(dict(endpoint=row, result=result), sort_keys=True, allow_nan=False) + "\n")
                        stream.flush()
                        endpoints.append(row)
                    print(json.dumps(dict(done=len(endpoints), total=plan["invocation_count"],
                        case=case["case_id"], budget=budget)), flush=True)
        # Only now validate saved scores and enumerate exact references.
        cases = {c["case_id"]: c for c in plan["cases"]}
        with (output / "traces.jsonl").open() as stream:
            for row, line in zip(endpoints, stream, strict=True):
                raw = json.loads(line)
                ceiling = int(row["budget_value"]) if row["budget_kind"] == "evaluations" else plan["cpu_candidate_ceiling"]
                row["unique_evaluations"] = audit_result(raw["result"], cases[row["case_id"]], row["method"], ceiling)
        references = {c["case_id"]: r for c in plan["cases"] if (r := reference(c)) is not None}
        for row in endpoints:
            if row["assessed_endpoint"] and row["case_id"] in references:
                optimum = references[row["case_id"]]["optimum"]["score_ms"]
                gap = (row["selected_score_ms"]-optimum)/max(abs(optimum), 1e-12)
                if gap < -1e-10:
                    raise ValueError("paid endpoint beat exact reference")
                row["exact_optimum_ms"], row["exact_relative_gap"] = optimum, max(0., gap)
        if len(endpoints) != plan["invocation_count"] or source_manifest() != manifest:
            raise ValueError("matrix incomplete or executed source changed")
        with (output / "endpoints.csv").open("w", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=list(endpoints[0]))
            writer.writeheader(); writer.writerows(endpoints)
        write_json(output / "endpoints.json", endpoints)
        write_json(output / "offline_references.json", references)
        receipt = dict(schema="stage6d/search-receipt/v1", completed=True, split=plan["split"],
            plan_sha256=sha(output / "plan.json"), plan_digest=digest(plan), invocations=len(endpoints),
            paid_calls=sum(r["evaluations"] for r in endpoints),
            missing_paid_endpoints=sum(not r["assessed_endpoint"] for r in endpoints),
            exact_reference_blocks=len(references), exact_reference_states=sum(r["state_count"] for r in references.values()),
            source_unchanged=True, source_files=len(manifest), source_manifest_sha256=sha(output / "source_manifest.json"),
            development_receipt=None if development_receipt is None else dict(path=str(Path(development_receipt).resolve()), sha256=sha(development_receipt)),
            python=sys.version, platform=platform.platform(), elapsed_seconds=time.time()-started,
            environment={k: __import__("os").environ.get(k) for k in ("OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "PYTHONDONTWRITEBYTECODE", "PYTHONPATH")},
            artifacts={p.name: sha(p) for p in output.iterdir() if p.is_file()})
        write_json(output / "receipt.json", receipt)
        return receipt
    except BaseException as exc:
        write_json(output / "failure.json", dict(completed=False, completed_invocations=len(endpoints),
            error=type(exc).__name__, message=str(exc), elapsed_seconds=time.time()-started))
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--split", choices=("development", "validation"), default="development")
    parser.add_argument("--plan-only", type=Path)
    parser.add_argument("--load-plan", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--development-receipt", type=Path)
    args = parser.parse_args()
    plan = json.loads(args.load_plan.read_text()) if args.load_plan else study_plan(args.split)
    validate_plan(plan)
    if args.plan_only:
        with args.plan_only.open("xb") as stream:
            stream.write(canonical(plan) + b"\n")
        return
    if args.output is None:
        parser.error("--output is required for execution")
    print(json.dumps(run_study(args.output, plan, development_receipt=args.development_receipt), sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
