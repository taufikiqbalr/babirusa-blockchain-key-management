"""Freeze and audit Stage 4 adaptive-controller functional integration."""
from __future__ import annotations

import argparse
import asyncio
from hashlib import sha256
import importlib.metadata
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import traceback
import xml.etree.ElementTree as ET

from abobft.stage4.audit import audit_case
from abobft.stage4.scenarios import adaptive_workflow, abort_workflow
from validate_test_receipt import validate_test_receipt


def write(path, value):
    with path.open("x") as stream:
        json.dump(value, stream, indent=2, sort_keys=True, allow_nan=False)
        stream.write("\n")


def file_hash(path):
    return sha256(path.read_bytes()).hexdigest()


def source_manifest(root):
    files = [root / "pyproject.toml", *root.glob("README*.md")]
    for folder in ("src", "scripts", "tests", "docs", "experiments"):
        files.extend(p for p in (root / folder).rglob("*") if p.is_file() and "__pycache__" not in p.parts)
    return {str(p.relative_to(root)): file_hash(p) for p in sorted(files)}


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", default="results/phase4_001")
    parser.add_argument("--reuse-tests", help="Reuse complete test evidence only when tested code hashes match")
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    output = (root / args.output).resolve()
    output.mkdir(parents=True, exist_ok=False)
    plan = json.loads((root / "experiments/phase4.json").read_text())
    before = source_manifest(root)
    frozen = json.loads((root / "results/phase3_001/source_manifest.json").read_text())
    old_root = Path("/home/taufik/li_babirusa_bft")
    old = json.loads((root / "results/phase1_002/previous_project_manifest.json").read_text())

    def preserve():
        if any(file_hash(root / p) != h for p, h in frozen.items()):
            raise RuntimeError("frozen Stage 1–3 sources changed")
        if any(file_hash(old_root / p) != h for p, h in old.items()):
            raise RuntimeError("earlier research artifacts changed")

    preserve()
    write(output / "plan.json", plan)
    write(output / "source_manifest.json", before)
    for relative in before:
        target = output / "source" / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(root / relative, target)
    write(output / "environment.json", {"python": sys.version, "executable": sys.executable,
        "platform": platform.platform(), "cryptography": importlib.metadata.version("cryptography"),
        "pytest": importlib.metadata.version("pytest"), "network": "actual localhost TCP",
        "storage": "SQLite WAL synchronous FULL", "controller_private_key_count": 0,
        "replica_private_key_count": 1, "fixture_keys_public": True,
        "faults": "declared process omissions and research readiness-response omissions",
        "performance_comparison": False})
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1", OPENBLAS_NUM_THREADS="1", OMP_NUM_THREADS="1",
        PYTHONPATH=str(root / "src") + os.pathsep + str(old_root / "src"))
    command = [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider",
        "--junitxml=" + str(output / "tests.junit.xml")]
    if args.reuse_tests:
        prior_tests = (root / args.reuse_tests).resolve()
        tested_source = json.loads((prior_tests / "source_manifest.json").read_text())
        tested_paths = {p for p in before if p.startswith(("src/", "tests/")) or p == "pyproject.toml"}
        if tested_paths != {p for p in tested_source if p.startswith(("src/", "tests/")) or p == "pyproject.toml"}:
            raise RuntimeError("reused test inventory differs from current tested code")
        if any(before[p] != tested_source[p] for p in tested_paths):
            raise RuntimeError("reused tests do not match current code and tests")
        if any(file_hash(prior_tests / "source" / p) != tested_source[p] for p in tested_paths):
            raise RuntimeError("reused test source archive does not match its manifest")
        prior_environment = json.loads((prior_tests / "environment.json").read_text())
        this_environment = json.loads((output / "environment.json").read_text())
        if any(prior_environment[key] != this_environment[key]
               for key in ("python", "executable", "platform", "cryptography", "pytest")):
            raise RuntimeError("reused test environment differs from current environment")
        copied = {}
        for filename in ("tests.junit.xml", "tests.stdout.log", "tests.stderr.log"):
            shutil.copy2(prior_tests / filename, output / filename)
            copied[filename] = file_hash(prior_tests / filename)
        previous_execution = json.loads((prior_tests / "test_execution.json").read_text())
        shutil.copy2(prior_tests / "test_execution.json", output / "original_test_execution.json")
        copied["original_test_execution.json"] = file_hash(prior_tests / "test_execution.json")
        write(output / "test_execution.json", {"reused_from": str(prior_tests),
            "original_execution": previous_execution, "evidence_sha256": copied,
            "tested_code_and_test_files_verified": len(tested_paths), "resampled": False})
    else:
        test = await asyncio.to_thread(subprocess.run, command, cwd=root, env=env,
            text=True, capture_output=True, timeout=180)
        (output / "tests.stdout.log").write_text(test.stdout)
        (output / "tests.stderr.log").write_text(test.stderr)
        write(output / "test_execution.json", {"command": command, "exit_code": test.returncode})
    tests = list(ET.parse(output / "tests.junit.xml").getroot().iter("testcase"))
    if any(case.find("skipped") is not None for case in tests):
        raise RuntimeError("validation cannot silently skip required tests")
    checked_tests = validate_test_receipt(output / "tests.junit.xml", json.loads((output / "test_execution.json").read_text()))
    known_failures = checked_tests["known_legacy_test_failures"]
    summaries, audits = [], []
    for entry in plan["cases"]:
        name = entry["name"]
        try:
            if entry.get("workflow") == "missing_readiness_abort":
                result = await abort_workflow(output / name, seed=entry["seed"])
            else:
                result = await adaptive_workflow(output / name, seed=entry["seed"], method=entry["method"],
                    restart_controller=entry["restart_controller"])
            write(output / (name + ".json"), result)
            if not result["checks"] or any(check is not True for check in result["checks"].values()):
                raise RuntimeError("functional case checks are incomplete")
            audited = audit_case(result, output / name, require_forecast_accounting=True)
            write(output / (name + "_audit.json"), audited)
            audits.append(audited)
            summaries.append({"name": name, "selector": entry["method"], "seed": entry["seed"],
                "checks": result["checks"], "replica_processes": result["replica_processes"],
                "distinct_finalized_orders": result["finalized_orders"],
                "global_original_operations": result["global_original_operations"],
                "controller_status_counts": audited["controller_status_counts"],
                "paid_evaluations": audited["controller_paid_evaluations"],
                "family_donation_calls": audited["controller_family_donation_calls"],
                "effective_family_transfers": audited["controller_effective_family_transfers"],
                "complete_search_invocation_cpu_ms": audited["controller_measured_invocation_cpu_ms"],
                "inclusive_controller_cycle_cpu_ms": audited["controller_inclusive_cycle_cpu_ms"],
                "polling_visibility_observations": audited["service_observation_count"]})
        except BaseException:
            (output / (name + "_failure.log")).write_text(traceback.format_exc())
            raise
    preserve()
    if source_manifest(root) != before:
        raise RuntimeError("sources changed during frozen validation")
    receipt = {"schema": "abobft-phase4-functional-receipt/v1", "completed": True,
        "tests_attempted": len(tests), "tests_passed": len(tests)-len(known_failures),
        "tests_failed_known_legacy": len(known_failures), "known_legacy_test_failures": known_failures,
        "tests_failed_stage4": 0, "tests_skipped": 0, "all_tests_passed": not known_failures,
        "functional_cases": len(summaries),
        "cases": summaries,
        "distinct_finalized_orders": sum(case["distinct_finalized_orders"] for case in summaries),
        "audits": audits, "earlier_stage_source_files_unchanged": len(frozen),
        "previous_research_files_unchanged": len(old), "controller_private_key_count": 0,
        "controller_restart_and_ordered_abort_validated": True,
        "family_donation_paid_provenance_validated": True,
        "same_controller_and_commit_assistance_for_all_selectors": True,
        "original_operation_conservation": True,
        "complete_security_proof": False, "arbitrary_delay_liveness": False,
        "forecast_calibrated": False, "performance_superiority_established": False,
        "joint_combinatorial_tree_optimization": False, "constant_archival_storage": False,
        "scope": "single_host_functional_controller_integration_not_paired_performance_trials"}
    write(output / "receipt.json", receipt)
    write(output / "artifact_manifest.json", {str(p.relative_to(output)): file_hash(p)
        for p in sorted(output.rglob("*")) if p.is_file() and p.name != "artifact_manifest.json"})
    print(json.dumps({k: v for k, v in receipt.items() if k not in {"audits", "cases"}}, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
