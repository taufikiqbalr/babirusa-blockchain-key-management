#!/usr/bin/env python3
"""Execute one frozen phase of the paired compact-runtime calibration plan."""
from __future__ import annotations

import argparse
import asyncio
from hashlib import sha256
import json
import os
from pathlib import Path
import platform
import shutil
import time

from abobft.common import ProtocolRejected, canonical, digest
from abobft.stage5.service import archive_closed_case
from abobft.stage5c.audit import audit_prefix
from abobft.stage6.calibration_service import calibration_plan, run_calibration_case
from abobft.stage6.measurements import extract_case, paired_observation, declared_scope, _certified_transition
from abobft.stage6.model import _verify_profile


ROOT = Path(__file__).resolve().parents[1]


def source_manifest():
    paths = list((ROOT / "src/abobft").rglob("*.py"))
    paths += list((ROOT / "tests").glob("test_stage6_*.py"))
    paths += [Path(__file__).resolve(), ROOT / "pyproject.toml"]
    return {str(path.relative_to(ROOT)): sha256(path.read_bytes()).hexdigest() for path in sorted(paths)}


def smoke_plan():
    plan = calibration_plan()
    runs = []
    for index, arm in enumerate(("retain", "switch")):
        original = next(item for item in plan["runs"] if item["arm"] == arm)
        runs.append(dict(original, index=index, seed=2026112099, pair_id="stage6-smoke-2026112099",
            split="smoke", arm=arm, trace_id=f"stage6-smoke-2026112099-{arm}",
            old_delay_seconds=.012, decision_offset_ms=1500,
            issues=[dict(offset_ms=0, kind="register"), dict(offset_ms=6000, kind="rotate"), dict(offset_ms=12000, kind="revoke")],
            offered_window_ms=15000, drain_ms=10000, transition_timeout_ms=18000))
    return dict(schema="stage6/paired-calibration-smoke-plan/v1", runs=runs, run_count=2,
        excluded_from_fit_calibration_validation=True)


def preflight_profile(path, plan, source):
    """Reject placeholders or wrong-scope profiles before validation starts."""
    path = Path(path)
    raw = path.read_bytes()
    profile = json.loads(raw)
    _verify_profile(profile)
    def require(value, text):
        if not value:
            raise ProtocolRejected("stage6 validation preflight: " + text)
    expected_splits = {split: sorted(block["pair_id"] for block in plan["blocks"] if block["split"] == split)
        for split in ("fit", "calibration", "validation")}
    require(profile.get("scope") == declared_scope(plan["runtime_id"]), "profile differs from exact runtime/engine/workload scope")
    require(profile.get("split_plan") == expected_splits, "profile differs from predeclared split plan")
    require(profile.get("frozen_before_validation") is True, "profile was not frozen before validation")
    require(type(profile.get("supported")) is bool, "explicit supported/unsupported profile")
    observations = profile.get("observations", [])
    require(isinstance(observations, list) and len(observations) == 9, "all nine fit/calibration block observations required")
    require(sorted((row.get("split"), row.get("block_id")) for row in observations)
        == sorted((split, identity) for split in ("fit", "calibration") for identity in expected_splits[split]),
        "profile observations must cover exact fit/calibration blocks and exclude validation")
    expected_input = [block for block in plan["blocks"] if block["split"] in ("fit", "calibration")]
    require(profile.get("input_seeds") == sorted(block["seed"] for block in expected_input)
        and profile.get("input_pair_ids") == sorted(block["pair_id"] for block in expected_input),
        "profile input seed/pair identities differ from frozen plan")
    receipt_path = path.parent / "fit_receipt.json"
    receipt_raw = receipt_path.read_bytes()
    receipt = json.loads(receipt_raw)
    require(receipt.get("schema") == "stage6/model-fit-receipt/v1"
        and receipt.get("profile_id") == profile["profile_id"]
        and receipt.get("profile_sha256") == sha256(raw).hexdigest(), "fitting receipt does not bind these frozen profile bytes")
    require(receipt.get("plan_digest") == digest(plan)
        and receipt.get("source_manifest_digest") == digest(source), "fitting plan/source differs from validation execution")
    require(receipt.get("fit_blocks") == 6 and receipt.get("calibration_blocks") == 3
        and receipt.get("validation_blocks_declared") == expected_splits["validation"], "fitting receipt block denominator")
    require(receipt.get("validation_outcomes_read") is False
        and receipt.get("frozen_before_validation_use") is True
        and receipt.get("no_refit_or_outcome_dependent_tuning") is True,
        "fitting receipt does not establish untouched validation")
    require(receipt.get("supported") is profile["supported"], "fitting receipt changes profile support")
    return profile, raw, receipt_raw


def smoke_transition_receipt(case, directory):
    """Integration smoke must finish its real handover; formal censoring stays."""
    transition = _certified_transition(directory, case)
    passed = (not transition["attempted"] if case["arm"] == "retain" else
        transition["attempted"] and transition["certified"] and transition["event_observed"])
    return dict(schema="stage6/smoke-transition-audit/v1", arm=case["arm"],
        transition=transition, passed=bool(passed), excluded_from_fit=True,
        scope="live integration requirement only; formal partial interventions remain unsupported measurements")


async def execute(args, plan):
    if args.smoke:
        if plan != smoke_plan():
            raise ValueError("smoke plan differs from complete frozen integration fixture")
        items = plan["runs"]
        phase = "smoke"
    else:
        if plan != calibration_plan():
            raise ValueError("requires exact complete declared paired calibration matrix")
        items = [item for item in plan["runs"] if item["split"] == args.phase]
        phase = args.phase
    if not items:
        raise ValueError("no predeclared phase rows")
    if phase == "validation" and args.frozen_profile is None:
        raise ValueError("validation requires --frozen-profile BEFORE any validation outcomes")
    source = source_manifest()
    frozen = None if args.frozen_profile is None else preflight_profile(args.frozen_profile, plan, source)
    args.output.mkdir(parents=True, exist_ok=False)
    args.active.mkdir(parents=True, exist_ok=True)
    for name, value in (("plan.json", plan), ("source_manifest.json", source)):
        (args.output / name).write_bytes(canonical(value) + b"\n")
    profile_receipt = None
    if args.frozen_profile is not None:
        profile, raw, fitting_receipt_raw = frozen
        (args.output / "profile_frozen_before_phase.json").write_bytes(raw)
        (args.output / "fitting_receipt_frozen_before_phase.json").write_bytes(fitting_receipt_raw)
        profile_receipt = dict(source_path=str(args.frozen_profile), sha256=sha256(raw).hexdigest(),
            profile_id=profile.get("profile_id"), frozen_before_phase=phase,
            fitting_receipt_sha256=sha256(fitting_receipt_raw).hexdigest())
        (args.output / "profile_freeze_receipt.json").write_bytes(canonical(profile_receipt) + b"\n")
    for name in source:
        path = args.output / "source" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(ROOT / name, path)
    host = dict(python=platform.python_version(), system=platform.platform(), logical_cpus=os.cpu_count(),
        load_average=os.getloadavg(), exclusive_host=False, cpu_pinning=False, started_at_unix=time.time(),
        timing_scope="shared host; randomized arm order within paired blocks; no unrelated jobs stopped")
    (args.output / "host_observation.json").write_bytes(canonical(host) + b"\n")
    rows, pairs, closed_by_pair = [], [], {}
    start = time.time()
    for item in items:
        if source_manifest() != source:
            raise RuntimeError("executed source changed; preserve prior outcomes and stop")
        name = f"{item['index']:02d}_{item['seed']}_{item['arm']}"
        print(json.dumps(dict(event="start", phase=phase, index=item["index"], name=name, total=len(items))), flush=True)
        active, closed = args.active / name, args.output / name
        case = await run_calibration_case(active, item)
        if not case["all_processes_stopped"]:
            raise RuntimeError("live replica remains; do not archive")
        archive = archive_closed_case(active, closed)
        error = None
        prefix = measurements = smoke_transition = None
        try:
            prefix = audit_prefix(case, closed)
            (closed / "prefix_audit.json").write_bytes(canonical(prefix) + b"\n")
            measurements = extract_case(closed)
            (closed / "measurements.json").write_bytes(canonical(measurements) + b"\n")
            if args.smoke:
                smoke_transition = smoke_transition_receipt(case, closed)
                (closed / "smoke_transition_audit.json").write_bytes(canonical(smoke_transition) + b"\n")
                if not smoke_transition["passed"]:
                    raise ProtocolRejected("smoke did not complete prescribed signed transition before cutoff")
        except Exception as exc:
            error = f"{type(exc).__name__}: {exc}"
            (closed / "audit_failure.json").write_bytes(canonical(dict(error=error)) + b"\n")
        row = dict(index=item["index"], pair_id=item["pair_id"], name=name, seed=item["seed"], arm=item["arm"],
            split=phase, archive=archive, completed=case["completed"], prefix_audit_passed=prefix is not None,
            extraction_passed=measurements is not None, error=error,
            smoke_transition_passed=None if smoke_transition is None else smoke_transition["passed"],
            case_sha256=sha256((closed / "case.json").read_bytes()).hexdigest())
        rows.append(row)
        closed_by_pair.setdefault(item["pair_id"], {})[item["arm"]] = closed
        paths = closed_by_pair[item["pair_id"]]
        if not args.smoke and len(paths) == 2 and all(r["completed"] and r["prefix_audit_passed"] and r["extraction_passed"]
                for r in rows if r["pair_id"] == item["pair_id"]):
            first_arm = next(entry["arm"] for entry in plan["runs"] if entry["pair_id"] == item["pair_id"])
            try:
                paired = paired_observation(paths, first_arm=first_arm, plan=plan)
                pairs.append(paired)
                (args.output / "paired_observations.json").write_bytes(canonical(pairs) + b"\n")
            except Exception as exc:
                error = row["error"] = f"{type(exc).__name__}: {exc}"
                (closed / "pairing_failure.json").write_bytes(canonical(dict(error=error)) + b"\n")
        (args.output / "progress.json").write_bytes(canonical(dict(runs=rows, pairs=len(pairs), total=len(items))) + b"\n")
        endpoint = None if case["metrics"] is None else case["metrics"]["tiers"]["global"]
        print(json.dumps(dict(event="finished", **row, global_endpoint=endpoint)), flush=True)
        if error is not None or not case["completed"]:
            break
    receipt = dict(schema="stage6/calibration-phase-receipt/v1", phase=phase, runs=rows, declared_phase_runs=len(items),
        completed_declared_phase=len(rows) == len(items), paired_blocks=len(pairs),
        all_runs_valid=all(row["completed"] and row["prefix_audit_passed"] and row["extraction_passed"]
            and row["error"] is None and (not args.smoke or row["smoke_transition_passed"] is True) for row in rows),
        source_dependencies_unchanged=source_manifest() == source, source_manifest_digest=digest(source),
        profile_frozen_before_phase=profile_receipt, elapsed_seconds=time.time() - start,
        selector_superiority_experiment=False, excluded_from_fit=args.smoke)
    (args.output / "receipt.json").write_bytes(canonical(receipt) + b"\n")
    print(json.dumps({key: value for key, value in receipt.items() if key != "runs"}), flush=True)
    if not all(receipt[key] for key in ("completed_declared_phase", "all_runs_valid", "source_dependencies_unchanged")):
        raise SystemExit(1)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plan-only", type=Path)
    parser.add_argument("--load-plan", type=Path)
    parser.add_argument("--phase", choices=("fit", "calibration", "validation"))
    parser.add_argument("--smoke", action="store_true")
    parser.add_argument("--frozen-profile", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--active", type=Path, default=ROOT / "results/stage6_active")
    args = parser.parse_args()
    expected = smoke_plan() if args.smoke else calibration_plan()
    plan = json.loads(args.load_plan.read_text()) if args.load_plan else expected
    if plan != expected:
        raise ValueError("loaded plan differs from complete predeclared plan")
    if args.plan_only:
        with args.plan_only.open("xb") as stream:
            stream.write(canonical(plan) + b"\n")
        print(json.dumps(dict(runs=plan["run_count"], plan=str(args.plan_only))))
    else:
        if args.output is None or (args.phase is None and not args.smoke):
            parser.error("--output and --phase required (or --smoke)")
        asyncio.run(execute(args, plan))
