"""Freeze, execute and audit stage-two actual-process functional validation."""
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
import xml.etree.ElementTree as ET

from abobft.stage2.evidence import audit_case
from abobft.stage2.scenarios import fault_workflow,optimizer_workflow,hierarchical_workflow


def write(path,value):
    path.write_text(json.dumps(value,indent=2,sort_keys=True,allow_nan=False)+"\n")


def file_hash(path): return sha256(path.read_bytes()).hexdigest()


def source_manifest(root):
    files=[root/"pyproject.toml",root/"README.md",root/"README_STAGE2.md"]
    for folder in ("src","scripts","tests","docs","experiments"):
        files.extend(p for p in (root/folder).rglob("*") if p.is_file() and "__pycache__" not in p.parts)
    return {str(p.relative_to(root)):file_hash(p) for p in sorted(files)}


async def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--output",default="results/phase2_001")
    args=parser.parse_args()
    root=Path(__file__).resolve().parents[1]
    output=(root/args.output).resolve()
    output.mkdir(parents=True,exist_ok=False)
    plan=json.loads((root/"experiments/phase2.json").read_text())
    before=source_manifest(root)
    phase1_manifest=json.loads((root/"results/phase1_002/source_manifest.json").read_text())
    if any(file_hash(root/p)!=expected for p,expected in phase1_manifest.items()):
        raise RuntimeError("phase-one source changed; preserve or separately version before proceeding")
    previous_manifest=json.loads((root/"results/phase1_002/previous_project_manifest.json").read_text())
    previous=Path("/home/taufik/li_babirusa_bft")
    if any(file_hash(previous/p)!=expected for p,expected in previous_manifest.items()):
        raise RuntimeError("earlier research artifacts changed")
    write(output/"plan.json",plan)
    write(output/"source_manifest.json",before)
    for relative in before:
        destination=output/"source"/relative
        destination.parent.mkdir(parents=True,exist_ok=True)
        shutil.copy2(root/relative,destination)
    write(output/"environment.json",dict(python=sys.version,executable=sys.executable,
        platform=platform.platform(),cryptography=importlib.metadata.version("cryptography"),
        numpy=importlib.metadata.version("numpy"),pytest=importlib.metadata.version("pytest"),
        network="localhost actual TCP",persistent_storage="SQLite WAL synchronous FULL"))
    env=dict(os.environ,PYTHONDONTWRITEBYTECODE="1",OPENBLAS_NUM_THREADS="1",OMP_NUM_THREADS="1",
             PYTHONPATH=str(root/"src")+os.pathsep+str(previous/"src"))
    command=[sys.executable,"-m","pytest","-q","-p","no:cacheprovider","--junitxml="+str(output/"tests.junit.xml")]
    # Test process is separate; all spawned replicas are explicitly closed by
    # their runtime or LocalDeployment before this returns.
    test=await asyncio.to_thread(subprocess.run,command,cwd=root,env=env,text=True,capture_output=True,timeout=120)
    (output/"tests.stdout.log").write_text(test.stdout)
    (output/"tests.stderr.log").write_text(test.stderr)
    write(output/"test_execution.json",dict(command=command,exit_code=test.returncode))
    if test.returncode: raise RuntimeError("tests failed; preserved logs and stopped")
    cases=list(ET.parse(output/"tests.junit.xml").getroot().iter("testcase"))
    if any(case.find("skipped") is not None for case in cases):
        raise RuntimeError("declared validation cannot silently skip bridge/network tests")
    workflows={"faults":fault_workflow,"optimizer":optimizer_workflow,"hierarchy":hierarchical_workflow}
    audits=[]
    summaries=[]
    for entry in plan["cases"]:
        name=entry["name"]
        result=await workflows[name](output/name,seed=entry["seed"])
        write(output/(name+".json"),result)
        if not all(result["checks"].values()) or result["finalized_orders"]!=entry["orders"]:
            raise RuntimeError("functional case did not meet its declared checks")
        audit=audit_case(json.loads((output/(name+".json")).read_text()),output/name,require_attestations=True)
        write(output/(name+"_audit.json"),audit)
        audits.append(audit)
        summaries.append(dict(case=name,seed=entry["seed"],replica_processes=result["replica_processes"],
                              finalized_orders=result["finalized_orders"],checks=result["checks"]))
    if source_manifest(root)!=before: raise RuntimeError("sources changed during validation")
    if any(file_hash(root/p)!=expected for p,expected in phase1_manifest.items()):
        raise RuntimeError("phase-one sources changed during validation")
    if any(file_hash(previous/p)!=expected for p,expected in previous_manifest.items()):
        raise RuntimeError("previous research artifacts changed during validation")
    receipt=dict(schema="abobft-phase2-functional-receipt/v1",completed=True,
        tests_passed=len(cases),tests_skipped=0,functional_cases=len(summaries),
        cases=summaries,finalized_orders=sum(x["finalized_orders"] for x in summaries),
        case_audits=audits,phase1_source_files_unchanged=len(phase1_manifest),
        previous_research_files_unchanged=len(previous_manifest),
        actual_process_TCP=True,one_private_key_per_replica=True,
        complete_security_proof=False,performance_superiority_established=False,
        autonomous_cross_layer_delivery=False,coordinated_multitier_optimizer=False,
        scope="single_host_actual_process_functional_validation")
    write(output/"receipt.json",receipt)
    write(output/"artifact_manifest.json",{str(p.relative_to(output)):file_hash(p)
        for p in sorted(output.rglob("*")) if p.is_file() and p.name!="artifact_manifest.json"})
    print(json.dumps({k:v for k,v in receipt.items() if k not in {"case_audits","cases"}},indent=2))


if __name__=="__main__": asyncio.run(main())
