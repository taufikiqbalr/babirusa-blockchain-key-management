#!/usr/bin/env python3
"""Freeze and execute every declared kernel/controller/selector development arm."""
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

from abobft.common import canonical
from abobft.stage5.service import archive_closed_case
from abobft.stage5c.audit import audit_prefix,audit_controller
from abobft.stage5c.service import service_plan,run_case

ROOT=Path(__file__).resolve().parents[1]


def source_manifest():
    paths=[p for p in (ROOT/'src/abobft').rglob('*.py')
        if 'stage5c' not in p.parts or p.name in {'__init__.py','node.py','service.py','audit.py',
            'forecast.py','search.py','controller.py','lifecycle.py','compaction.py'}]
    paths+=[Path(__file__).resolve()]
    paths+=list((ROOT/'tests').glob('test_stage5c_*.py'))
    return {str(p.relative_to(ROOT)):sha256(p.read_bytes()).hexdigest() for p in sorted(paths)}


async def execute(args,plan,profile):
    if plan!=service_plan(profile['profile_id']):raise ValueError('requires exact complete declared service matrix')
    args.output.mkdir(parents=True,exist_ok=False)
    args.active.mkdir(parents=True,exist_ok=True)
    source=source_manifest()
    for name,value in [('plan.json',plan),('frozen_profile.json',profile),('source_manifest.json',source)]:
        (args.output/name).write_bytes(canonical(value)+b'\n')
    host=dict(python=platform.python_version(),system=platform.platform(),
        logical_cpus=os.cpu_count(),load_average=os.getloadavg(),
        exclusive_host=False,cpu_pinning=False,started_at_unix=time.time(),
        timing_scope='shared host, randomized arm order within each seed; no unrelated jobs stopped')
    (args.output/'host_observation.json').write_bytes(canonical(host)+b'\n')
    for name in source:
        path=args.output/'source'/name;path.parent.mkdir(parents=True,exist_ok=True)
        shutil.copyfile(ROOT/name,path)
    rows=[];started=time.time()
    for item in plan['runs']:
        if source_manifest()!=source:raise RuntimeError('executed source changed; preserve evidence and stop')
        name=f"{item['index']:02d}_{item['seed']}_{item['arm']}"
        print(json.dumps(dict(event='start',index=item['index'],name=name,total=plan['run_count'])),flush=True)
        active=args.active/name;closed=args.output/name
        case=await run_case(active,item,profile)
        if not case['all_processes_stopped']:raise RuntimeError('live replica remains; do not archive')
        archive=archive_closed_case(active,closed)
        prefix=controller=None;error=None
        try:
            prefix=audit_prefix(case,closed)
            (closed/'prefix_audit.json').write_bytes(canonical(prefix)+b'\n')
            controller=audit_controller(case,closed)
            (closed/'controller_audit.json').write_bytes(canonical(controller)+b'\n')
        except Exception as exc:
            error=f'{type(exc).__name__}: {exc}'
            (closed/'audit_failure.json').write_bytes(canonical(dict(error=error))+b'\n')
        row=dict(index=item['index'],name=name,seed=item['seed'],arm=item['arm'],
            controller=item['controller'],method=item['method'],kernel=item['kernel'],archive=archive,
            completed=case['completed'],prefix_audit_passed=prefix is not None,
            controller_audit_passed=controller is not None,error=error,
            case_sha256=sha256((closed/'case.json').read_bytes()).hexdigest())
        rows.append(row)
        (args.output/'progress.json').write_bytes(canonical(dict(runs=rows,total=plan['run_count']))+b'\n')
        endpoint=None if case['metrics'] is None else case['metrics']['tiers']['global']
        print(json.dumps(dict(event='finished',**row,global_endpoint=endpoint)),flush=True)
        if error is not None or not case['completed']:break
    receipt=dict(schema='stage5c/service-receipt/v1',runs=rows,declared_runs=plan['run_count'],
        completed_declared_matrix=len(rows)==plan['run_count'],
        all_runs_valid=all(r['completed'] and r['prefix_audit_passed'] and r['controller_audit_passed'] for r in rows),
        source_dependencies_unchanged=source_manifest()==source,profile_id=profile['profile_id'],
        elapsed_seconds=time.time()-started,confirmation=False)
    (args.output/'receipt.json').write_bytes(canonical(receipt)+b'\n')
    print(json.dumps({k:v for k,v in receipt.items() if k!='runs'}),flush=True)
    if not all(receipt[k] for k in ('completed_declared_matrix','all_runs_valid','source_dependencies_unchanged')):
        raise SystemExit(1)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--profile',type=Path,required=True)
    parser.add_argument('--plan-only',type=Path)
    parser.add_argument('--load-plan',type=Path)
    parser.add_argument('--output',type=Path)
    parser.add_argument('--active',type=Path,default=ROOT/'results/stage5c_active')
    args=parser.parse_args();profile=json.loads(args.profile.read_text())
    plan=json.loads(args.load_plan.read_text()) if args.load_plan else service_plan(profile['profile_id'])
    if plan!=service_plan(profile['profile_id']):raise ValueError('loaded plan differs from complete declared matrix')
    if args.plan_only:
        with args.plan_only.open('xb') as stream:stream.write(canonical(plan)+b'\n')
        print(json.dumps(dict(runs=plan['run_count'],plan=str(args.plan_only))))
    else:
        if args.output is None:parser.error('--output required')
        asyncio.run(execute(args,plan,profile))
