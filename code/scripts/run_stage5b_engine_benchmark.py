#!/usr/bin/env python3
"""Freeze and execute matched four-process static ordering cases without overwrite."""
from __future__ import annotations
import argparse
import asyncio
from hashlib import sha256
import json
from pathlib import Path
import shutil
import sys

from abobft.common import digest
from abobft.stage5b.engine_benchmark import benchmark_plan,run_case,source_manifest
from abobft.stage5.service import archive_closed_case


async def run(args):
    plan=benchmark_plan()
    if args.load_plan:
        loaded=json.loads(Path(args.load_plan).read_text())
        if loaded!=plan:raise ValueError("loaded plan differs from the explicit supported outcome-free plan")
        plan=loaded
    if args.plan_only:
        path=Path(args.plan_only)
        with path.open('x') as stream:stream.write(json.dumps(plan,indent=2)+'\n')
        print(json.dumps(dict(plan=str(path),plan_digest=digest(plan),runs=len(plan['runs']))));return 0
    if not args.output or not args.active_root:raise ValueError('--output and --active-root are required to execute')
    output=Path(args.output);output.mkdir(parents=True,exist_ok=False)
    active=Path(args.active_root);active.mkdir(parents=True,exist_ok=False)
    before=source_manifest()
    (output/'plan.json').write_text(json.dumps(plan,indent=2)+'\n')
    (output/'sources_before.json').write_text(json.dumps(before,indent=2)+'\n')
    project=Path(__file__).resolve().parents[1]
    for name in before:
        target=output/'source'/name;target.parent.mkdir(parents=True,exist_ok=True)
        shutil.copyfile(project/name,target)
    records=[]
    for item in plan['runs']:
        if source_manifest()!=before:raise RuntimeError('runtime source drift before a run; earlier outcomes retained')
        folder=active/item['run_id'];destination=output/item['run_id']
        if shutil.disk_usage(active).free<512*1024**2:raise OSError('SSD free-space guard stopped the next run')
        try:
            result=await run_case(folder,item,plan)
            if not result["all_processes_stopped"]:
                raise RuntimeError("live process remains; active evidence preserved without archiving")
            archived=archive_closed_case(folder,destination)
            row=dict(item=item,execution_completed=result['execution_completed'],errors=result['errors'],
                measurement=result['measurement'],process_cpu_ms=result['cpu']['process_cpu_ms'],
                audit_passed=bool(result['audit'] and result['audit'].get('passed')),archive=archived)
        except Exception as exc:
            row=dict(item=item,execution_completed=False,errors=[dict(type=type(exc).__name__,message=str(exc))])
            if folder.exists():
                case_path=folder/'case.json'
                stopped=case_path.is_file() and json.loads(case_path.read_text()).get('all_processes_stopped') is True
                if stopped:row['archive']=archive_closed_case(folder,destination)
                else:row['unarchived_active_evidence']=str(folder)
        records.append(row)
        with (output/'progress.jsonl').open('a') as stream:stream.write(json.dumps(row)+'\n')
        print(json.dumps(dict(run=item['run_id'],completed=row['execution_completed'],errors=row['errors'])),flush=True)
        if row.get('unarchived_active_evidence'):break
    after=source_manifest()
    receipt=dict(schema=plan['schema'],plan_digest=digest(plan),runs=records,
        sources_unchanged=before==after,completed_declared_matrix=len(records)==len(plan['runs']),
        all_executions_completed=all(r['execution_completed'] for r in records),
        all_public_audits_passed=all(r.get('audit_passed',False) for r in records),
        source_manifest=before,source_manifest_after=after,
        interpretation='development only; finite static prototype comparison, not capacity/hierarchical service/optimizer superiority',
        file_sha256={str(p.relative_to(output)):sha256(p.read_bytes()).hexdigest() for p in output.rglob('*') if p.is_file()})
    (output/'receipt.json').write_text(json.dumps(receipt,indent=2)+'\n')
    return 0 if receipt['sources_unchanged'] and receipt['completed_declared_matrix'] and receipt['all_executions_completed'] and receipt['all_public_audits_passed'] else 1


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--plan-only');p.add_argument('--load-plan')
    p.add_argument('--output');p.add_argument('--active-root');args=p.parse_args()
    raise SystemExit(asyncio.run(run(args)))

if __name__=='__main__':main()
