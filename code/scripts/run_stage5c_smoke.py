#!/usr/bin/env python3
"""Integration-only checks, excluded from fit and comparative endpoints."""
import argparse
import asyncio
from copy import deepcopy
import json
from pathlib import Path

from abobft.common import canonical
from abobft.stage5.service import archive_closed_case
from abobft.stage5c.service import service_plan,run_case
from abobft.stage5c.audit import audit_prefix,audit_controller


async def execute(args):
    profile=json.loads(args.profile.read_text());args.output.mkdir(parents=True,exist_ok=False)
    args.active.mkdir(parents=True,exist_ok=True)
    records=[]
    for index,(seed,mode,kernel,kind) in enumerate([
            (2026111597,'prepared_only','original','pipeline'),
            (2026111598,'structural','compact','pipeline'),
            (2026111599,'structural','compact','handover')]):
        item=deepcopy(service_plan(profile['profile_id'])['runs'][0])
        item.update(index=index,seed=seed,trace_id=f'stage5c-smoke-{seed}',arm=f'{mode}_{kernel}_{kind}',
            controller=mode,kernel=kernel,method='babirusa',case=kind,split='integration_only',
            issues=[dict(offset_ms=0,kind='register')],offered_window_ms=4000,
            drain_ms=16000 if kind=='handover' else 8000,fault=None)
        active=args.active/item['arm'];directory=args.output/item['arm']
        print(json.dumps(dict(event='start',arm=item['arm'])),flush=True)
        case=await run_case(active,item,profile)
        if not case['all_processes_stopped']:raise RuntimeError('replicas still live')
        archive=archive_closed_case(active,directory)
        prefix=audit_prefix(case,directory)
        (directory/'prefix_audit.json').write_bytes(canonical(prefix)+b'\n')
        controller=audit_controller(case,directory)
        (directory/'controller_audit.json').write_bytes(canonical(controller)+b'\n')
        record=dict(arm=item['arm'],completed=case['completed'],errors=case['runtime_errors'],
            controller_audit=controller,archive=archive)
        records.append(record)
        print(json.dumps(record),flush=True)
        if not case['completed']:raise RuntimeError('integration incomplete')
    (args.output/'receipt.json').write_bytes(canonical(dict(completed=True,runs=records,
        excluded_from_calibration_and_performance=True))+b'\n')


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    for name in ('profile','output','active'):parser.add_argument('--'+name,type=Path,required=True)
    asyncio.run(execute(parser.parse_args()))
