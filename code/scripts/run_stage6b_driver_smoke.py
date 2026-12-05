#!/usr/bin/env python3
"""Two-arm integration smoke of the corrected decision-prefix driver.

This quieter, separately declared workload is not part of the research pilot
comparison, a model calibration set, or evidence of optimizer superiority.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
from pathlib import Path
import platform
import shutil
import time

from abobft.common import digest
from abobft.stage5.service import archive_closed_case
from abobft.stage5c.audit import audit_prefix
from abobft.stage6.finality_v2 import extract_finality
from abobft.stage6.measurements import _certified_transition
from abobft.stage6.pilot_v2 import pilot_plan, run_pilot_case
from run_stage6b_review import ROOT, file_hash, resources, source_manifest, write_json


def smoke_plan():
    base = pilot_plan()
    seed = 2026120199
    pair_id = f"stage6b-driver-smoke-{seed}"
    issues = [dict(owner_slot=0, offset_ms=0, kind="register", cohort="warmup")]
    issues += [dict(owner_slot=slot, offset_ms=offset+1000*(slot-1),
                   kind=kind, cohort="postdecision")
        for slot in (1, 2, 3)
        for offset, kind in ((6500, "register"), (9500, "rotate"), (12500, "revoke"))]
    issues.sort(key=lambda row: (row["offset_ms"], row["owner_slot"]))
    runs = []
    for index, arm in enumerate(("retain", "switch")):
        runs.append(dict(base["runs"][0], index=index, seed=seed,
            pair_id=pair_id, arm=arm, split="integration_smoke",
            trace_id=f"{pair_id}-{arm}", case="driver_integration_smoke",
            old_delay_seconds=.006, issues=issues, snapshot_offset_ms=4600,
            decision_offset_ms=6000, offered_window_ms=17000, drain_ms=10000))
    return dict(schema="stage6b/decision-driver-smoke-plan/v1", runs=runs,
        run_count=2, pair_count=1, runtime_id=base["runtime_id"],
        observer_revision=base["observer_revision"], declared_before_outcomes=True,
        fixed_arm_order=["retain", "switch"],
        purpose="integration smoke only: common decision refresh and continued fixed offers",
        workload="one warmup registration; nine primary records; fixed6s decision;27s cutoff;H8",
        difference_from_pilot="quieter warmup, later snapshot/decision/primary offers; fresh seed; fixed arm order",
        excluded_from_research_comparisons=True, optimizer_executed=False,
        profile_fit_or_refit=False,
        success_requires="both complete administrative windows, exact signed prefix audits, all planned offers dispatched, mature primary follow-up, and one certified switch",
        limitations="one synthetic shared-host pair; no performance ranking, capacity, causal or safety-proof claim")


def smoke_manifest():
    manifest = source_manifest()
    manifest[str(Path(__file__).resolve().relative_to(ROOT))] = file_hash(__file__)
    return dict(sorted(manifest.items()))


async def execute(args, plan):
    source = smoke_manifest()
    args.output.mkdir(parents=True, exist_ok=False)
    args.active.mkdir(parents=True, exist_ok=True)
    write_json(args.output/"plan.json", plan)
    write_json(args.output/"source_manifest.json", source)
    for name in source:
        target = args.output/"source"/name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(ROOT/name, target)
    write_json(args.output/"host_observation.json", dict(started_at_unix=time.time(),
        python=platform.python_version(), logical_cpus=os.cpu_count(),
        load_average=os.getloadavg(), exclusive_host=False, cpu_pinning=False))
    started = time.time()
    rows = []
    for item in plan["runs"]:
        if smoke_manifest() != source:
            raise RuntimeError("source changed; preserve previous cases")
        name = f"{item['index']:02d}_{item['seed']}_{item['arm']}"
        print(json.dumps(dict(event="start", name=name, total=2)), flush=True)
        active, closed = args.active/name, args.output/name
        case = await run_pilot_case(active, item)
        if not case["all_processes_stopped"]:
            raise RuntimeError("live replicas remain; do not archive")
        archive = archive_closed_case(active, closed)
        prefix = measured = transition = None
        error = None
        try:
            prefix = audit_prefix(case, closed)
            write_json(closed/"prefix_audit.json", prefix)
            transition = _certified_transition(closed, case)
            write_json(closed/"transition_audit.json", transition)
            measured = extract_finality(closed, cohort_filter="postdecision")
            write_json(closed/"finality_v2.json", measured)
            write_json(closed/"resources.json", resources(closed))
        except Exception as exc:
            error = f"{type(exc).__name__}: {exc}"
            write_json(closed/"audit_failure.json", dict(error=error))
        planned = {op["operation_id"] for op in case["cohort"]}
        dispatched = {e["operation_id"] for e in case["events"] if e["kind"] == "dispatch"}
        primary = [] if measured is None else measured["original_endpoints"]
        row = dict(name=name, arm=item["arm"], archive=archive,
            completed=case["completed"], prefix_audit_passed=prefix is not None,
            extraction_passed=measured is not None, error=error,
            planned_originals=len(planned), dispatched_originals=len(dispatched),
            exact_dispatch_set=planned == dispatched,
            all_primary_followup_mature=bool(primary) and all(r["mature_followup"] for r in primary),
            baseline_supported=bool((case.get("baseline_summary") or {}).get("supported")),
            transition=transition, case_sha256=file_hash(closed/"case.json"))
        rows.append(row)
        write_json(args.output/"progress.json", dict(runs=rows, total=2))
        print(json.dumps(dict(event="finished", **row)), flush=True)
        if error is not None or not case["completed"]:
            break
    completed = len(rows) == 2 and all(r["completed"] and r["prefix_audit_passed"]
        and r["extraction_passed"] and r["exact_dispatch_set"]
        and r["all_primary_followup_mature"] and r["error"] is None for r in rows)
    switched = any(r["arm"] == "switch" and (r["transition"] or {}).get("certified") for r in rows)
    unchanged = smoke_manifest() == source
    receipt = dict(schema="stage6b/decision-driver-smoke-receipt/v1",
        completed=completed, integration_passed=completed and switched and unchanged,
        certified_switch_observed=switched, runs=rows, declared_runs=2,
        source_dependencies_unchanged=unchanged, source_manifest_digest=digest(source),
        elapsed_seconds=time.time()-started, optimizer_executed=False,
        profile_fit_or_refit=False, excluded_from_research_comparisons=True)
    write_json(args.output/"receipt.json", receipt)
    print(json.dumps({k:v for k,v in receipt.items() if k != "runs"}), flush=True)
    if not receipt["integration_passed"]:
        raise SystemExit(1)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plan-only", type=Path)
    parser.add_argument("--load-plan", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--active", type=Path, default=ROOT/"results/stage6b_smoke_active")
    args = parser.parse_args()
    expected = smoke_plan()
    if args.plan_only:
        if args.plan_only.exists():
            raise SystemExit("refuse to overwrite a frozen plan")
        write_json(args.plan_only, expected)
        return
    if args.load_plan is None or args.output is None:
        parser.error("use --plan-only or both --load-plan and --output")
    plan = json.loads(args.load_plan.read_text())
    if plan != expected:
        raise SystemExit("frozen plan differs from current declared smoke")
    asyncio.run(execute(args, plan))


if __name__ == "__main__":
    main()
