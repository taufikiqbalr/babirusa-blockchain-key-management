#!/usr/bin/env python3
"""A new, frozen development screen of shared legacy/measured switching policies."""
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

from abobft.common import canonical
from abobft.stage5.audit import audit_case
from abobft.stage5.service import archive_closed_case
from abobft.stage5b.adaptive_controller import audit_measured_controller
from abobft.stage5b.adaptive_service import adaptive_service_plan, run_adaptive_case

ROOT=Path(__file__).resolve().parents[1]


def validate_plan(plan,profile_id):
    """This runner executes one declared matrix, never an outcome-selected subset."""
    if plan!=adaptive_service_plan(profile_id):
        raise ValueError('loaded plan differs from the complete predeclared 16-cell matrix')


def manifest():
    names={'telemetry.py','instrumented_node.py','calibration_service.py','calibration.py','measurements.py',
           'adaptive_service.py','adaptive_controller.py','measured_selection.py'}
    paths=[p for p in (ROOT/'src/abobft').rglob('*.py') if 'stage5b' not in p.parts or p.name in names]
    paths += [Path(__file__).resolve()]
    paths += sorted((ROOT/'tests').glob('test_stage5b_controller*.py'))
    paths += [ROOT/'tests/test_stage5b_adaptive_service.py']
    return {str(p.relative_to(ROOT)):sha256(p.read_bytes()).hexdigest() for p in sorted(paths)}


async def execute(args,plan,profile):
    validate_plan(plan,profile['profile_id'])
    args.output.mkdir(parents=True,exist_ok=False)
    (args.output/'plan.json').write_bytes(canonical(plan)+b'\n')
    (args.output/'frozen_profile.json').write_bytes(canonical(profile)+b'\n')
    source=manifest()
    (args.output/'source_manifest.json').write_bytes(canonical(source)+b'\n')
    for name in source:
        path=args.output/'source'/name;path.parent.mkdir(parents=True,exist_ok=True);shutil.copyfile(ROOT/name,path)
    args.active.mkdir(parents=True,exist_ok=True)
    started=time.time();runs=[]
    for item in plan['runs']:
        if source!=manifest():raise RuntimeError('executed controller/harness source changed; preserve results and stop')
        name=f"{item['index']:02d}_{item['seed']}_{item['policy_model']}_{item['method']}"
        active=args.active/name;archived=args.output/name
        print(json.dumps(dict(event='start',name=name,index=item['index'],total=plan['run_count'])),flush=True)
        result=await run_adaptive_case(active,item,profile)
        if not result['all_processes_stopped']:raise RuntimeError('live replicas remain; do not archive')
        moved=archive_closed_case(active,archived)
        try:
            prefix=audit_case(result,archived)
            (archived/'prefix_audit.json').write_bytes(canonical(prefix)+b'\n')
            controller=audit_measured_controller(archived)
            (archived/'controller_audit.json').write_bytes(canonical(controller)+b'\n')
            error=None
        except Exception as exc:
            prefix=controller=None;error=f'{type(exc).__name__}: {exc}'
            (archived/'audit_failure.json').write_bytes(canonical(dict(error=error))+b'\n')
        row=dict(index=item['index'],name=name,seed=item['seed'],case=item['case'],
            policy_model=item['policy_model'],method=item['method'],trace_id=item['trace_id'],
            completed=result['completed'],prefix_audit_passed=prefix is not None,
            controller_audit_passed=controller is not None,error=error,archive=moved,
            case_sha256=sha256((archived/'case.json').read_bytes()).hexdigest())
        runs.append(row)
        (args.output/'progress.json').write_bytes(canonical(dict(runs=runs,total=plan['run_count']))+b'\n')
        print(json.dumps(dict(event='finished',**row,global_endpoint=None if result['metrics'] is None else result['metrics']['tiers']['global'])),flush=True)
        if not result['completed'] or error is not None:break
    receipt=dict(schema='stage5b/adaptive-service-receipt/v1',runs=runs,declared_runs=plan['run_count'],
        completed_declared_matrix=len(runs)==plan['run_count'],
        all_runs_valid=all(row['completed'] and row['prefix_audit_passed'] and row['controller_audit_passed'] for row in runs),
        source_dependencies_unchanged=manifest()==source,profile_id=profile['profile_id'],
        elapsed_seconds=time.time()-started,confirmation=False)
    (args.output/'receipt.json').write_bytes(canonical(receipt)+b'\n')
    print(json.dumps(receipt),flush=True)
    if (not receipt['completed_declared_matrix'] or not receipt['all_runs_valid']
            or not receipt['source_dependencies_unchanged']):raise SystemExit(1)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--profile',required=True,type=Path)
    parser.add_argument('--plan-only',type=Path)
    parser.add_argument('--load-plan',type=Path)
    parser.add_argument('--output',type=Path)
    parser.add_argument('--active',type=Path,default=ROOT/'results/stage5_active')
    args=parser.parse_args()
    profile=json.loads(args.profile.read_text())
    plan=json.loads(args.load_plan.read_text()) if args.load_plan else adaptive_service_plan(profile['profile_id'])
    if plan['profile_id']!=profile['profile_id']:raise RuntimeError('profile differs from frozen service plan')
    validate_plan(plan,profile['profile_id'])
    if args.plan_only:
        with args.plan_only.open('xb') as stream:stream.write(canonical(plan)+b'\n')
        print(json.dumps(dict(runs=plan['run_count'],plan=str(args.plan_only))));return
    if args.output is None:parser.error('--output required')
    asyncio.run(execute(args,plan,profile))


if __name__=='__main__':main()
