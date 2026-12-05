"""Freeze and audit autonomous separate-process stage-three correctness cases."""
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

from abobft.stage3.scenarios import hierarchical_outage_workflow
from abobft.stage3.recovery_scenario import run_recovery_workflow
from abobft.stage3.transition_scenario import run_transition_scenario
from abobft.stage3.scenarios import collect_case


def write(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True, allow_nan=False) + "\n")


def file_hash(path):
    return sha256(path.read_bytes()).hexdigest()


def source_manifest(root):
    files = [root / "pyproject.toml", *root.glob("README*.md")]
    for folder in ("src", "scripts", "tests", "docs", "experiments"):
        files.extend(p for p in (root / folder).rglob("*") if p.is_file() and "__pycache__" not in p.parts)
    return {str(p.relative_to(root)): file_hash(p) for p in sorted(files)}


async def recovery(directory, seed):
    raw = await run_recovery_workflow(directory, seed=seed)
    config = json.loads((directory / "local-0.config.json").read_text())
    reference = next(iter(raw["final_histories"].values()))
    return {"completed": raw["passed"], "seed": seed, "replica_processes": 8,
        "chains": 1, "topology": {}, "finalized_orders": len(reference),
        "statuses": raw["final_statuses"], "public_registry": config["registry"],
        "checks": {case["case"]: case["passed"] for case in raw["cases"]},
        "orders": [{"chain": "local-0", "sequence": i + 1, "certificate": cert}
                   for i, cert in enumerate(reference)],
        "driver_delivered_checkpoints": 0, "driver_installed_proof_batches": 0,
        "driver_requested_catchup": 0, "fault_details": raw,
        "scope": "single_host_multiprocess_TCP_functional_validation_not_performance_comparison"}


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", default="results/phase3_001")
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    output = (root / args.output).resolve()
    output.mkdir(parents=True, exist_ok=False)
    plan = json.loads((root / "experiments/phase3.json").read_text())
    before = source_manifest(root)
    frozen = json.loads((root / "results/phase2_001/source_manifest.json").read_text())
    prior = Path("/home/taufik/li_babirusa_bft")
    prior_manifest = json.loads((root / "results/phase1_002/previous_project_manifest.json").read_text())

    def assert_preserved():
        if any(file_hash(root / p) != h for p, h in frozen.items()):
            raise RuntimeError("frozen earlier-stage sources changed")
        if any(file_hash(prior / p) != h for p, h in prior_manifest.items()):
            raise RuntimeError("earlier research artifacts changed")

    assert_preserved()
    write(output / "plan.json", plan)
    write(output / "source_manifest.json", before)
    for relative in before:
        target = output / "source" / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(root / relative, target)
    write(output / "environment.json", {"python": sys.version, "executable": sys.executable,
        "platform": platform.platform(), "cryptography": importlib.metadata.version("cryptography"),
        "numpy": importlib.metadata.version("numpy"), "pytest": importlib.metadata.version("pytest"),
        "network": "actual localhost TCP", "storage": "SQLite WAL synchronous FULL",
        "private_keys": "one own key per replica process; public deterministic research fixtures"})
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1", OPENBLAS_NUM_THREADS="1", OMP_NUM_THREADS="1",
               PYTHONPATH=str(root / "src") + os.pathsep + str(prior / "src"))
    command = [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider",
               "--junitxml=" + str(output / "tests.junit.xml")]
    test = await asyncio.to_thread(subprocess.run, command, cwd=root, env=env,
                                   text=True, capture_output=True, timeout=180)
    (output / "tests.stdout.log").write_text(test.stdout)
    (output / "tests.stderr.log").write_text(test.stderr)
    write(output / "test_execution.json", {"command": command, "exit_code": test.returncode})
    if test.returncode:
        raise RuntimeError("tests failed; logs retained")
    testcases = list(ET.parse(output / "tests.junit.xml").getroot().iter("testcase"))
    if any(case.find("skipped") is not None for case in testcases):
        raise RuntimeError("validation must not silently skip tests")
    from abobft.stage3.audit import audit_case
    workflows = {"recovery": recovery, "outage": hierarchical_outage_workflow,
                 "transition": lambda path, seed: run_transition_scenario(path, seed=seed, collect_case=collect_case)}
    summaries, audits = [], []
    for entry in plan["cases"]:
        name = entry["name"]
        try:
            result = await workflows[name](output / name, seed=entry["seed"])
            write(output / (name + ".json"), result)
            if not result["checks"] or any(value is not True for value in result["checks"].values()):
                raise RuntimeError("case checks must be explicit passing booleans")
            audit = audit_case(result, output / name)
            write(output / (name + "_audit.json"), audit)
            summaries.append({"name": name, "seed": entry["seed"], "checks": result["checks"],
                "replica_processes": result["replica_processes"], "finalized_orders": result["finalized_orders"]})
            audits.append(audit)
        except BaseException:
            (output / (name + "_failure.log")).write_text(traceback.format_exc())
            raise
    assert_preserved()
    if source_manifest(root) != before:
        raise RuntimeError("sources changed during validation; this is not a frozen run")
    receipt = {"schema": "abobft-phase3-functional-receipt/v1", "completed": True,
        "tests_passed": len(testcases), "tests_skipped": 0,
        "functional_cases": len(summaries), "cases": summaries, "audits": audits,
        "finalized_orders": sum(case["finalized_orders"] for case in summaries),
        "earlier_stage_source_files_unchanged": len(frozen),
        "previous_research_files_unchanged": len(prior_manifest),
        "autonomous_cross_layer_delivery": True, "automatic_certified_catchup": True,
        "actual_process_TCP": True, "one_private_key_per_replica": True,
        "complete_security_proof": False, "arbitrary_delay_liveness": False,
        "constant_archival_storage": False, "performance_superiority_established": False,
        "coordinated_multitier_optimizer": False,
        "scope": "single_host_actual_process_functional_validation"}
    write(output / "receipt.json", receipt)
    write(output / "artifact_manifest.json", {str(p.relative_to(output)): file_hash(p)
        for p in sorted(output.rglob("*")) if p.is_file() and p.name != "artifact_manifest.json"})
    print(json.dumps({k: v for k, v in receipt.items() if k not in {"audits", "cases"}}, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
