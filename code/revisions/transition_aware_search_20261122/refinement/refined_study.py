"""Validation dispatch for the exact prepared-duration implementation.

The original development runner and controller remain byte-identical. This
entry point changes only the explicitly recorded controller module and adds its
equivalence evidence and prospective analysis plan to the source bindings.
"""
from pathlib import Path
import argparse
from concurrent.futures import ProcessPoolExecutor
import json
import multiprocessing

import experiment_study as study
from controller_study import read, save, sha
import refined_controller

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
_base_source_bindings = study.source_bindings


def controller_module():
    if Path(refined_controller.__file__).resolve() != HERE / 'refined_controller.py':
        raise RuntimeError('Unexpected refined controller path')
    return refined_controller


def source_bindings():
    result = _base_source_bindings()
    paths = set(HERE.glob('*.py')) | set((HERE/'tests').glob('*.py'))
    for name in ('archived_duration_equivalence.json', 'engineering_benchmark.json', 'REFINEMENT.md'):
        paths.add(HERE/name)
    for name in ('VALIDATION_ANALYSIS_PLAN.md', 'VALIDATION_ANALYSIS_FREEZE.json', 'experiment_report.py',
                 'test_analysis_validation.py'):
        paths.add(ROOT/'analysis'/name)
    for path in paths:
        result[str(path)] = sha(path)
    analysis = read(ROOT/'analysis/VALIDATION_ANALYSIS_FREEZE.json')
    for path, expected in analysis['sources'].items():
        if sha(path) != expected:
            raise RuntimeError('Prospective validation analysis changed: '+path)
    equivalence=read(HERE/'archived_duration_equivalence.json')
    if equivalence.get('valid') is not True or equivalence.get('episodes')!=192 or equivalence.get('callbacks')!=768:
        raise RuntimeError('Complete archived duration equivalence is required')
    return result


study.controller_module = controller_module
study.source_bindings = source_bindings


def _audit_worker(payload):
    expected,item,block=payload
    if item['assignment']!=expected or item['status']!='completed' or sha(item['path'])!=item['sha256']:
        raise RuntimeError('Incomplete or changed native assignment')
    raw=read(item['path'])
    if raw['assignment']!=expected:
        raise RuntimeError('Raw assignment changed')
    return study.audit_episode(raw,read(block['public_path']),read(block['future_path'])[expected['workload']])


def audit_parallel(output,workers=4):
    """Independent processes after all native measurements have stopped."""
    output=Path(output).resolve()
    if (output/'audit.json').exists():
        raise RuntimeError('Preserve original audit')
    plan,terminal=study.verify_plan(output),read(output/'terminal.json')
    if not terminal['all_native_calls_stopped'] or not terminal['scientific_complete']:
        raise RuntimeError('Complete native timing must finish before parallel audit')
    payloads=[(expected,item,plan['blocks'][expected['block']])
        for expected,item in zip(plan['runs'],terminal['runs'],strict=True)]
    rows=[]
    with ProcessPoolExecutor(max_workers=workers,mp_context=multiprocessing.get_context('fork')) as executor:
        for row in executor.map(_audit_worker,payloads,chunksize=1):
            rows.append(row)
            if row['index']%28==0:
                print(json.dumps(dict(audit_index=row['index'],valid=row['valid'],workers=workers)),flush=True)
    receipt=dict(valid=len(rows)==len(plan['runs']) and all(row['valid'] for row in rows),
        episodes=len(rows),decisions=sum(len(row['decisions']) for row in rows),runs=rows,
        source_guard=study.guard(plan),execution=dict(workers=workers,isolated_processes=True,
            native_timing_complete_before_start=True,same_per_episode_objective_and_service_auditor=True))
    save(output/'audit.json',receipt)
    if not receipt['valid']:
        raise RuntimeError('Invalid audit')


if __name__ == '__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('action',choices=('prepare','run','audit','freeze_revision'))
    parser.add_argument('--output',required=True)
    parser.add_argument('--revision-freeze')
    parser.add_argument('--development',default='development001')
    parser.add_argument('--workers',type=int,default=4)
    args=parser.parse_args()
    if args.action=='prepare':
        study.prepare(args.output,'validation',4,tuple(study.ALLOWANCES),args.revision_freeze)
    elif args.action=='freeze_revision':
        study.freeze_revision(args.development,args.output)
    elif args.action=='audit':
        audit_parallel(args.output,args.workers)
    else:
        getattr(study,args.action)(args.output)
