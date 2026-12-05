#!/usr/bin/env python3
"""Run declared correctness fixtures, tests and bounded exploration.

The output intentionally contains no TPS, global latency, p-values or claimed
optimizer wins. Such results require the future real-message consensus engine.
"""
from __future__ import annotations

import argparse
from hashlib import sha256
import importlib.metadata
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import xml.etree.ElementTree as ET

from abobft.audit import replay_case
from abobft.bounded import run_bounded_checks
from abobft.common import canonical
from abobft.studies import exercise_hierarchy


def write(path,value):
    path.write_text(json.dumps(value,indent=2,sort_keys=True,allow_nan=False)+"\n")


def file_hash(path):
    return sha256(path.read_bytes()).hexdigest()


def sources(root):
    paths=[root/"pyproject.toml",root/"README.md"]
    for folder in ("src","scripts","tests","docs","experiments"):
        paths.extend(p for p in (root/folder).rglob("*")
                     if p.is_file() and "__pycache__" not in p.parts)
    return {str(p.relative_to(root)):file_hash(p) for p in sorted(paths)}


def previous_sources(previous):
    paths=[previous/"pyproject.toml"]
    for folder in ("src","scripts","tests","docs"):
        paths.extend(p for p in (previous/folder).rglob("*")
                     if p.is_file() and p.suffix in {".py",".md",".json",".toml"}
                     and "__pycache__" not in p.parts)
    for folder in ("manuscript/aip_draft_019","manuscript/aip_draft_021"):
        paths.extend(p for p in (previous/folder).rglob("*")
                     if p.is_file() and "__pycache__" not in p.parts)
    return {str(p.relative_to(previous)):file_hash(p) for p in sorted(set(paths))}


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--output",default="results/phase1_001")
    parser.add_argument("--previous-project",default="/home/taufik/li_babirusa_bft")
    args=parser.parse_args()
    root=Path(__file__).resolve().parents[1]
    output=(root/args.output).resolve()
    output.mkdir(parents=True,exist_ok=False)
    previous=Path(args.previous_project)
    plan=json.loads((root/"experiments/phase1.json").read_text())
    source_before=sources(root)
    previous_before=previous_sources(previous)
    write(output/"source_manifest.json",source_before)
    write(output/"previous_project_manifest.json",previous_before)
    write(output/"plan.json",plan)
    write(output/"environment.json",dict(python=sys.version,executable=sys.executable,
        platform=platform.platform(),cryptography=importlib.metadata.version("cryptography"),
        numpy=importlib.metadata.version("numpy"),pytest=importlib.metadata.version("pytest"),
        inherited_project=str(previous),thread_limits=dict(OPENBLAS_NUM_THREADS="1",OMP_NUM_THREADS="1")))
    env=dict(os.environ,PYTHONPATH=str(root/"src")+os.pathsep+str(previous/"src"),
             PYTHONDONTWRITEBYTECODE="1",OPENBLAS_NUM_THREADS="1",OMP_NUM_THREADS="1")
    command=[sys.executable,"-m","pytest","-q","-p","no:cacheprovider",
             "--junitxml="+str(output/"tests.junit.xml")]
    test=subprocess.run(command,cwd=root,env=env,text=True,capture_output=True,timeout=120)
    (output/"tests.stdout.log").write_text(test.stdout)
    (output/"tests.stderr.log").write_text(test.stderr)
    write(output/"test_execution.json",dict(command=command,exit_code=test.returncode))
    if test.returncode:
        raise RuntimeError("prototype tests failed; preserved logs and stopped")
    suites=ET.parse(output/"tests.junit.xml").getroot()
    test_cases=list(suites.iter("testcase"))
    if any(case.find("skipped") is not None for case in test_cases):
        raise RuntimeError("declared bridge validation cannot silently skip tests")
    bounded=run_bounded_checks(max_depth=plan["bounded_max_depth"])
    write(output/"bounded_exploration.json",bounded)
    if bounded["unresolved_violations"]:
        raise RuntimeError("bounded exploration found a counterexample; preserved result")
    traces=output/"traces"
    traces.mkdir()
    summaries=[]
    audits=[]
    for seed in plan["fixture_seeds"]:
        for variant in [None,*plan["selectors"]]:
            case=exercise_hierarchy(seed,variant)
            path=traces/f"{seed}_{variant or 'fixed_disjoint_fixture'}.json"
            write(path,case)
            # Audit the bytes actually saved, rather than the live object.
            audit=replay_case(json.loads(path.read_text()))
            audits.append(dict(audit,trace_file=str(path.relative_to(output)),sha256=file_hash(path)))
            proposal=case["selector_proposal"]
            summaries.append(dict(seed=seed,selector=case["selector"],
                finalized_orders=case["finalized_orders"],global_original_operations=case["global_operations"],
                all_checks_passed=all(case["checks"].values()),
                paid_search_evaluations=None if proposal is None else proposal["evaluations"],
                stop_reason=None if proposal is None else proposal["paid_audit"]["native"]["stop_reason"],
                family_donation_paid=None if proposal is None else proposal["paid_audit"]["native"]["family_donation_calls"],
                scope="integration_correctness_not_service_performance"))
    write(output/"case_summaries.json",summaries)
    write(output/"saved_trace_replay_audit.json",audits)
    if sources(root) != source_before:
        raise RuntimeError("prototype sources changed during validation")
    if previous_sources(previous) != previous_before:
        raise RuntimeError("previous project sources/publication artifacts changed during validation")
    receipt=dict(schema="abobft-phase1-receipt/v1",completed=True,
        tests_passed=len(test_cases),tests_skipped=0,correctness_cases=len(summaries),
        all_cases_passed=all(x["all_checks_passed"] for x in summaries),
        replay_verified_orders=sum(x["verified_orders"] for x in audits),
        previous_files_unchanged=len(previous_before),prototype_source_files=len(source_before),
        bounded=bounded,
        network_consensus_implemented=False,distributed_safety_proof_completed=False,
        performance_superiority_established=False,coordinated_multitier_search_implemented=False,
        novelty_established=False,
        scope="conditional_ordered_BFT_log_correctness_prototype")
    write(output/"receipt.json",receipt)
    write(output/"artifact_manifest.json",{str(p.relative_to(output)):file_hash(p)
        for p in sorted(output.rglob("*")) if p.is_file() and p.name != "artifact_manifest.json"})
    print(json.dumps({k:v for k,v in receipt.items() if k != "bounded"},indent=2))


if __name__ == "__main__":
    main()
