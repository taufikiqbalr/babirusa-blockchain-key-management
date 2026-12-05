#!/usr/bin/env python3
"""Two live integration checks; excluded from calibration and service endpoints."""
from __future__ import annotations
import argparse
import asyncio
from copy import deepcopy
import json
from pathlib import Path

from abobft.common import canonical
from abobft.stage5.audit import audit_case
from abobft.stage5.service import archive_closed_case
from abobft.stage5b.adaptive_controller import audit_measured_controller
from abobft.stage5b.adaptive_service import adaptive_service_plan,run_adaptive_case


async def execute(args):
    profile=json.loads(args.profile.read_text())
    args.output.mkdir(parents=True,exist_ok=False)
    args.active.mkdir(parents=True,exist_ok=True)
    base=adaptive_service_plan(profile['profile_id'])['runs'][0]
    records=[]
    for model,seed in [('legacy',2026110698),('measured',2026110699)]:
        item=deepcopy(base)
        item.update(seed=seed,case='pipeline',policy_model=model,method='babirusa',
            split='integration_only',trace_id=f'stage5b-adaptive-smoke-{seed}',
            issues=[dict(offset_ms=0,kind='register')],
            offered_window_ms=4000,drain_ms=8000,fault=None)
        active=args.active/model
        case=await run_adaptive_case(active,item,profile)
        if not case['all_processes_stopped']:raise RuntimeError('live process remains')
        directory=args.output/model
        archive=archive_closed_case(active,directory)
        prefix=audit_case(case,directory)
        (directory/'prefix_audit.json').write_bytes(canonical(prefix)+b'\n')
        controller=audit_measured_controller(directory)
        (directory/'controller_audit.json').write_bytes(canonical(controller)+b'\n')
        record=dict(model=model,seed=seed,completed=case['completed'],
            runtime_errors=case['runtime_errors'],controller=controller,archive=archive)
        records.append(record)
        print(json.dumps(record),flush=True)
        if not case['completed']:raise RuntimeError('integration arm incomplete')
    receipt=dict(schema='stage5b/adaptive-smoke/v1',runs=records,
        integration_only=True,excluded_from_fit_and_performance=True)
    (args.output/'receipt.json').write_bytes(canonical(receipt)+b'\n')


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--profile',type=Path,required=True)
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--active',type=Path,required=True)
    asyncio.run(execute(parser.parse_args()))
