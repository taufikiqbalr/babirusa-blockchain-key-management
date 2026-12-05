#!/usr/bin/env python3
"""Frozen baseline/revised multi-owner progress experiments; no optimizer runs."""
from __future__ import annotations

import argparse
import asyncio
from hashlib import sha256
import importlib.metadata
import json
import os
from pathlib import Path
import platform
import random
import shutil
import subprocess
import sys
import time


ROOT = Path(__file__).resolve().parents[1]
DEFAULT_BASELINE = Path("/mnt/hdd/taufik_abobft_stage6c_20261030/baseline_001/source")
OBSERVER = "stage6b/v3_decision_prefix_refresh"


def encoded(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def write_json(path, value):
    Path(path).write_bytes(encoded(value) + b"\n")


def file_hash(path):
    h = sha256()
    with Path(path).open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def source_manifest(root):
    root = Path(root)
    paths = [p for folder in ("src", "tests", "scripts")
             for p in (root / folder).rglob("*.py")]
    paths.append(root / "pyproject.toml")
    return {str(p.relative_to(root)): file_hash(p) for p in sorted(paths)}


def runtime_identity(root):
    package = Path(root) / "src/abobft"
    source = {str(p.relative_to(package)): file_hash(p)
              for p in sorted(package.rglob("*.py"))
              if "stage6" not in p.relative_to(package).parts}
    return "stage5c_completed_slot_archival_v1:" + sha256(encoded(source)).hexdigest()


def make_plan(baseline=DEFAULT_BASELINE, revised=ROOT):
    roots = dict(baseline=Path(baseline).resolve(), revised=Path(revised).resolve())
    baseline_receipt = roots["baseline"].parent / "manifest.json"
    baseline_archive_hash = None
    if baseline_receipt.is_file():
        archived = json.loads(baseline_receipt.read_text())["files"]
        if any(file_hash(roots["baseline"] / name) != value for name, value in archived.items()):
            raise ValueError("preserved baseline archive differs from its manifest")
        baseline_archive_hash = file_hash(baseline_receipt)
    manifests = {name: source_manifest(path) for name, path in roots.items()}
    for name in ("pilot_v2.py", "telemetry_v2.py", "finality_v2.py"):
        key = "src/abobft/stage6/" + name
        if manifests["baseline"][key] != manifests["revised"][key]:
            raise ValueError("baseline/revised observers differ: " + name)
    runs = []

    def add(seed, revision, scenario, arm, issues, *, quiet=False):
        pair = f"stage6c-{scenario}-{seed}"
        runs.append(dict(index=len(runs), seed=seed, revision=revision,
            scenario=scenario, pair_id=pair, arm=arm, split="engineering_diagnostic",
            trace_id=f"{pair}-{revision}-{arm}", case=f"stage6c_{scenario}",
            target_chain="global-0", runtime_id=runtime_identity(roots[revision]),
            old_delay_seconds=.006, candidate_delay_seconds=.001,
            other_tiers_delay_seconds=.001, issues=issues,
            snapshot_offset_ms=4600 if quiet else 2600,
            decision_offset_ms=6000 if quiet else 4000,
            offered_window_ms=17000 if quiet else 15000, drain_ms=10000,
            deadline_ms=8000, transition_timeout_ms=18000,
            observation_period_ms=120, probe_rounds=3, probe_round_interval_ms=80,
            maximum_snapshot_age_ms=5000, observer_revision=OBSERVER,
            final_status_timeout_seconds=3, shutdown_grace_seconds=30,
            fault_start_ms=None, fault_restore_ms=None))

    warmup = [dict(owner_slot=0, offset_ms=t, kind=k, cohort="warmup")
              for t, k in ((0, "register"), (1000, "rotate"), (2000, "revoke"))]

    def primary(quiet=False, burst=False):
        return [dict(owner_slot=slot, offset_ms=t + (2000 if quiet else 0)
                     + (0 if burst else 1000 * (slot - 1)), kind=kind,
                     cohort="postdecision") for slot in (1, 2, 3)
                for t, kind in ((4500, "register"), (7500, "rotate"), (10500, "revoke"))]

    for seed in range(2026121001, 2026121004):
        revisions = ["baseline", "revised"]
        random.Random(seed + 601).shuffle(revisions)
        for revision in revisions:
            add(seed, revision, "matched_progress", "retain", warmup + primary())
    quiet_warmup = [dict(owner_slot=0, offset_ms=0, kind="register", cohort="warmup")]
    for arm in ("retain", "switch"):
        add(2026121091, "revised", "handover", arm, quiet_warmup + primary(quiet=True), quiet=True)
    add(2026121092, "revised", "burst", "retain", quiet_warmup + primary(quiet=True, burst=True), quiet=True)
    for item in runs:
        item["issues"] = sorted(item["issues"], key=lambda r: (r["offset_ms"], r["owner_slot"]))
    return dict(schema="stage6c/multi-owner-progress-plan/v1", runs=runs,
        run_count=9, matched_pairs=3, baseline_source_root=str(roots["baseline"]),
        baseline_archive_manifest_sha256=baseline_archive_hash,
        source_manifests=manifests, observer_revision=OBSERVER,
        declared_before_outcomes=True, optimizer_executed=False, profile_fit_or_refit=False,
        purpose="shared-runtime progress improvement; matched retained committees, separate integration scenarios",
        primary="all nine planned postdecision originals; H8 per tier and observation endpoint",
        stop_rule="stop after first technical failure; retain all declared runs and all observed failures",
        limitations=["three paired synthetic shared-host blocks are engineering evidence, not optimizer superiority",
                     "handover and burst are separate revised-only integration checks, not matched performance evidence",
                     "no caching mechanism, MARL, learned selection or consensus-kernel change",
                     "unexposed originals and incomplete follow-up remain unidentified; no replacement trials"])


def worker_command(source, item_path, active):
    command = [sys.executable, str(Path(__file__).resolve()), "--worker",
               "--source-root", str(source), "--item", str(item_path), "--active", str(active)]
    env = dict(os.environ, PYTHONPATH=str(Path(source) / "src"),
               PYTHONDONTWRITEBYTECODE="1", OPENBLAS_NUM_THREADS="1", OMP_NUM_THREADS="1")
    return command, env


def worker(source, item_path, active):
    source = Path(source).resolve()
    sys.path.insert(0, str(source / "src"))
    import abobft
    from abobft.stage6.calibration_service import runtime_identity as actual_identity
    from abobft.stage6.pilot_v2 import run_pilot_case
    package = Path(abobft.__file__).resolve()
    if not package.is_relative_to(source / "src"):
        raise RuntimeError("worker imported the wrong source tree")
    item = json.loads(Path(item_path).read_text())
    if item["runtime_id"] != actual_identity():
        raise RuntimeError("worker runtime fingerprint differs from frozen plan")
    case = asyncio.run(run_pilot_case(active, item))
    write_json(Path(active) / "worker_receipt.json", dict(source_root=str(source),
        module_file=str(package), runtime_id=actual_identity(),
        all_processes_stopped=case["all_processes_stopped"], completed=case["completed"],
        python=sys.version, executable=sys.executable))


def run_worker(source, item_path, active, log_prefix):
    command, env = worker_command(source, item_path, active)
    write_json(Path(str(log_prefix) + ".command.json"), dict(command=command, cwd=str(source),
        environment={k: env[k] for k in ("PYTHONPATH", "PYTHONDONTWRITEBYTECODE", "OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS")}))
    with Path(str(log_prefix) + ".stdout.log").open("xb") as out, Path(str(log_prefix) + ".stderr.log").open("xb") as err:
        result = subprocess.run(command, cwd=source, env=env, stdout=out, stderr=err, check=False)
    return result.returncode


def execution_dependencies():
    # Imports happen only in the parent after source selection. Baseline workers
    # import their own library in a separate interpreter.
    sys.path.insert(0, str(ROOT / "src"))
    from abobft.stage5.service import archive_closed_case
    from abobft.stage5c.audit import audit_prefix
    from abobft.stage6.finality_v2 import extract_finality
    from abobft.stage6.measurements import _certified_transition
    from run_stage6b_review import resources
    return archive_closed_case, audit_prefix, extract_finality, _certified_transition, resources


def execute(args, plan):
    roots = dict(baseline=Path(plan["baseline_source_root"]), revised=ROOT)
    expected = plan["source_manifests"]
    if any(source_manifest(root) != expected[name] for name, root in roots.items()):
        raise ValueError("source changed since plan freeze")
    args.output.mkdir(parents=True, exist_ok=False)
    args.active.mkdir(parents=True, exist_ok=True)
    write_json(args.output / "plan.json", plan)
    write_json(args.output / "source_manifest.json", expected)
    for revision, manifest in expected.items():
        for name in manifest:
            dest = args.output / "source" / revision / name
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(roots[revision] / name, dest)
    frozen = {revision: args.output / "source" / revision for revision in roots}
    if any(source_manifest(path) != expected[name] for name, path in frozen.items()):
        raise RuntimeError("source copy verification failed before execution")
    write_json(args.output / "host_observation.json", dict(started_at_unix=time.time(),
        python=sys.version, executable=sys.executable, cryptography=importlib.metadata.version("cryptography"),
        platform=platform.platform(), logical_cpus=os.cpu_count(), load_average=os.getloadavg(),
        exclusive_host=False, cpu_pinning=False, plan_sha256=file_hash(args.output / "plan.json")))
    archive, audit, extract, transition_audit, resource_usage = execution_dependencies()
    workers = args.output / "workers"
    workers.mkdir()
    rows, changed = [], False
    started = time.time()
    for item in plan["runs"]:
        if any(source_manifest(path) != expected[name] for name, path in roots.items()) or any(
                source_manifest(path) != expected[name] for name, path in frozen.items()):
            changed = True
            break
        name = f"{item['index']:02d}_{item['seed']}_{item['revision']}_{item['arm']}"
        active, closed = args.active / name, args.output / name
        item_path = workers / (name + ".item.json")
        write_json(item_path, item)
        print(json.dumps(dict(event="start", name=name, total=plan["run_count"])), flush=True)
        code = run_worker(frozen[item["revision"]], item_path, active, workers / name)
        row = {k: item[k] for k in ("index", "scenario", "revision", "pair_id", "seed", "arm")}
        row.update(name=name, completed=False, prefix_audit_passed=False, extraction_passed=False,
                   error=None, baseline_supported=False, transition=None, worker_returncode=code)
        try:
            case = json.loads((active / "case.json").read_text())
            if not case["all_processes_stopped"]:
                raise RuntimeError("live replicas remain; active evidence must not be archived")
            row["archive"] = archive(active, closed)
            row.update(completed=case["completed"], case_sha256=file_hash(closed / "case.json"),
                       baseline_supported=bool((case.get("baseline_summary") or {}).get("supported")))
            prefix = audit(case, closed)
            write_json(closed / "prefix_audit.json", prefix)
            row["prefix_audit_passed"] = True
            transition = transition_audit(closed, case)
            write_json(closed / "transition_audit.json", transition)
            row["transition"] = transition
            measured = extract(closed, cohort_filter="postdecision")
            write_json(closed / "finality_v2.json", measured)
            write_json(closed / "resources.json", resource_usage(closed))
            row["extraction_passed"] = True
            planned = {op["operation_id"] for op in case["cohort"]}
            dispatched = {e["operation_id"] for e in case["events"] if e["kind"] == "dispatch"}
            primary = measured["original_endpoints"]
            row.update(planned_originals=len(planned), dispatched_originals=len(dispatched),
                       exact_dispatch_set=planned == dispatched,
                       all_primary_followup_mature=bool(primary) and all(r["mature_followup"] for r in primary))
            if code != 0:
                raise RuntimeError(f"worker exited with return code {code}")
            if not row["exact_dispatch_set"] or not row["all_primary_followup_mature"]:
                raise RuntimeError("fixed dispatch or mature primary follow-up requirement failed")
        except Exception as exc:
            row["error"] = f"{type(exc).__name__}: {exc}"
            write_json(workers / (name + ".failure.json"), dict(error=row["error"]))
        rows.append(row)
        write_json(args.output / "progress.json", dict(runs=rows, total=plan["run_count"]))
        print(json.dumps(dict(event="finished", **row)), flush=True)
        if row["error"] is not None or not row["completed"]:
            break
    unchanged = not changed and all(source_manifest(path) == expected[name] for name, path in roots.items()) and all(
        source_manifest(path) == expected[name] for name, path in frozen.items())
    complete = len(rows) == plan["run_count"] and all(r["completed"] and r["prefix_audit_passed"]
        and r["extraction_passed"] and r.get("exact_dispatch_set") and r.get("all_primary_followup_mature")
        and r["error"] is None for r in rows)
    receipt = dict(schema="stage6c/multi-owner-progress-receipt/v1", runs=rows,
        declared_runs=plan["run_count"], completed=complete, source_dependencies_unchanged=unchanged,
        source_manifest_digest=sha256(encoded(expected)).hexdigest(),
        plan_sha256=file_hash(args.output / "plan.json"), elapsed_seconds=time.time()-started,
        optimizer_executed=False, profile_fit_or_refit=False,
        scope="runtime engineering; no optimizer superiority, held-out forecast or consensus safety-proof claim")
    write_json(args.output / "receipt.json", receipt)
    if not complete or not unchanged:
        raise SystemExit(1)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--plan-only", type=Path)
    p.add_argument("--load-plan", type=Path)
    p.add_argument("--baseline-source", type=Path, default=DEFAULT_BASELINE)
    p.add_argument("--output", type=Path)
    p.add_argument("--active", type=Path, default=ROOT / "results/stage6c_active")
    p.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    p.add_argument("--source-root", type=Path, help=argparse.SUPPRESS)
    p.add_argument("--item", type=Path, help=argparse.SUPPRESS)
    args = p.parse_args()
    if args.worker:
        if args.source_root is None or args.item is None:
            p.error("worker requires source root and item")
        worker(args.source_root, args.item, args.active)
        return
    expected = make_plan(args.baseline_source)
    if args.plan_only:
        with args.plan_only.open("xb") as stream:
            stream.write(encoded(expected) + b"\n")
        return
    if args.load_plan is None or args.output is None:
        p.error("use --plan-only or --load-plan with --output")
    plan = json.loads(args.load_plan.read_text())
    if plan != expected:
        raise SystemExit("frozen plan differs from declared source/workload")
    execute(args, plan)


if __name__ == "__main__":
    main()
