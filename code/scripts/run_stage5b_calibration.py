#!/usr/bin/env python3
"""Train on nine timing traces, freeze the profile, then open six validation traces."""
from __future__ import annotations
import argparse
import asyncio
from hashlib import sha256
import json
from pathlib import Path
import shutil
import subprocess
import sys
import time

from abobft.common import canonical, digest
from abobft.stage5.audit import audit_case
from abobft.stage5.service import archive_closed_case
from abobft.stage5b.calibration import fit, evaluate_profile
from abobft.stage5b.calibration_service import calibration_plan, run_calibration_case
from abobft.stage5b.measurements import extract_case

ROOT=Path(__file__).resolve().parents[1]


def manifest():
    paths=list((ROOT/'src'/'abobft').rglob('*.py'))
    # Other teams' engine/attribution/controller modules are not imported by
    # these timing processes or fitting functions. Pin executed dependencies,
    # not an unsupported claim that every unrelated project file is frozen.
    allowed={'telemetry.py','instrumented_node.py','calibration_service.py','calibration.py','measurements.py'}
    paths=[p for p in paths if 'stage5b' not in p.parts or p.name in allowed]
    paths += [Path(__file__).resolve(),ROOT/'tests/test_stage5b_telemetry.py',
              ROOT/'tests/test_stage5b_calibration.py',ROOT/'tests/test_stage5b_measurements.py']
    return {str(p.relative_to(ROOT)):sha256(p.read_bytes()).hexdigest() for p in sorted(paths)}


async def execute(args, plan):
    args.output.mkdir(parents=True,exist_ok=False)
    (args.output/'plan.json').write_bytes(canonical(plan)+b'\n')
    source=manifest()
    (args.output/'source_manifest.json').write_bytes(canonical(source)+b'\n')
    for name in source:
        target=args.output/'source'/name
        target.parent.mkdir(parents=True,exist_ok=True)
        shutil.copyfile(ROOT/name,target)
    test_args=[sys.executable,'-m','pytest','-q','tests/test_stage5b_telemetry.py',
        'tests/test_stage5b_calibration.py','tests/test_stage5b_measurements.py',
        '--junitxml='+str(args.output/'tests.xml')]
    with (args.output/'tests.log').open('w') as log:
        tested=subprocess.run(test_args,stdout=log,stderr=subprocess.STDOUT)
    (args.output/'test_execution.json').write_bytes(canonical(dict(command=test_args,exit_code=tested.returncode))+b'\n')
    if tested.returncode:raise RuntimeError('frozen timing/model tests failed; do not execute calibration')
    args.active.mkdir(parents=True,exist_ok=True)
    runs=[];train=[];validation=[];profile=None;profile_hash=None
    started=time.time()
    for item in plan['runs']:
        if manifest()!=source:raise RuntimeError('executed timing/fitting dependency changed; stop and preserve evidence')
        if item['split']=='validation' and profile is None:
            training_ids=[row['trace_id'] for row in plan['runs'] if row['split']=='training']
            profile=fit(train,training_ids,engine='pbft-inspired-ed25519',min_samples=3,safety_factor=1.25)
            (args.output/'training_observations.json').write_bytes(canonical(train)+b'\n')
            (args.output/'frozen_profile.json').write_bytes(canonical(profile)+b'\n')
            profile_hash=sha256((args.output/'frozen_profile.json').read_bytes()).hexdigest()
            (args.output/'profile_freeze_receipt.json').write_bytes(canonical(dict(
                profile_id=profile['profile_id'],profile_file_sha256=profile_hash,
                frozen_at_ms=time.time()*1000,training_trace_ids=training_ids,
                validation_runs_executed=0,training_observations=len(train),fit_inputs='training only'))+b'\n')
            print(json.dumps(dict(event='profile_frozen',profile_id=profile['profile_id'],observations=len(train))),flush=True)
        name=f"{item['index']:02d}_{item['seed']}_{item['split']}_{item['case']}"
        active=args.active/name;archived=args.output/name
        print(json.dumps(dict(event='start',name=name,index=item['index'],total=len(plan['runs']))),flush=True)
        result=await run_calibration_case(active,item)
        if not result['all_processes_stopped']:
            raise RuntimeError('live process remains; keep active evidence on SSD')
        archived_receipt=archive_closed_case(active,archived)
        try:
            audited=audit_case(result,archived)
            (archived/'audit.json').write_bytes(canonical(audited)+b'\n')
            extracted=extract_case(archived)
            (archived/'measurements.json').write_bytes(canonical(extracted)+b'\n')
            error=None
        except Exception as exc:
            audited=None;extracted=None;error=f'{type(exc).__name__}: {exc}'
            (archived/'audit_failure.json').write_bytes(canonical(dict(error=error))+b'\n')
        row=dict(name=name,index=item['index'],trace_id=item['trace_id'],split=item['split'],case=item['case'],
            completed=result['completed'],audit_passed=audited is not None,error=error,archive=archived_receipt,
            case_sha256=sha256((archived/'case.json').read_bytes()).hexdigest(),
            measurement_count=0 if extracted is None else len(extracted['observations']))
        runs.append(row)
        if extracted is not None:
            (train if item['split']=='training' else validation).extend(extracted['observations'])
        (args.output/'progress.json').write_bytes(canonical(dict(runs=runs,total=len(plan['runs'])))+b'\n')
        print(json.dumps(dict(event='finished',**row)),flush=True)
        if not row['completed'] or not row['audit_passed']:break
        if profile is not None and sha256((args.output/'frozen_profile.json').read_bytes()).hexdigest()!=profile_hash:
            raise RuntimeError('frozen training profile changed after validation started')
    if profile is not None:
        (args.output/'validation_observations.json').write_bytes(canonical(validation)+b'\n')
        (args.output/'validation_errors.json').write_bytes(canonical(evaluate_profile(validation,profile))+b'\n')
    receipt=dict(schema='stage5b/calibration-receipt/v1',runs=runs,declared_runs=len(plan['runs']),
        completed_declared_matrix=len(runs)==len(plan['runs']),all_cases_passed=all(row['completed'] and row['audit_passed'] for row in runs),
        source_dependencies_unchanged=manifest()==source,profile_id=None if profile is None else profile['profile_id'],
        training_observations=len(train),validation_observations=len(validation),
        elapsed_s=time.time()-started,scope='calibration and new development validation, not independent confirmation')
    (args.output/'receipt.json').write_bytes(canonical(receipt)+b'\n')
    print(json.dumps(receipt),flush=True)
    if not receipt['completed_declared_matrix'] or not receipt['all_cases_passed']:raise SystemExit(1)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--plan-only',type=Path)
    parser.add_argument('--load-plan',type=Path)
    parser.add_argument('--output',type=Path)
    parser.add_argument('--active',type=Path,default=ROOT/'results/stage5_active')
    args=parser.parse_args()
    plan=json.loads(args.load_plan.read_text()) if args.load_plan else calibration_plan()
    if args.plan_only:
        with args.plan_only.open('xb') as out:out.write(canonical(plan)+b'\n')
        print(json.dumps(dict(plan=str(args.plan_only),runs=len(plan['runs']))));return
    if args.output is None:parser.error('--output required')
    asyncio.run(execute(args,plan))


if __name__=='__main__':main()
