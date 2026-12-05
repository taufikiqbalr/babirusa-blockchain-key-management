#!/usr/bin/env python3
"""Two runtime pairs and separate paid-selector/burst integration diagnostics."""
from __future__ import annotations

import argparse
import asyncio
from copy import deepcopy
import json
import os
from pathlib import Path
import random
import subprocess
import sys

import run_stage6c_progress as common

BASE = Path('/mnt/hdd/taufik_abobft_stage6d_20261030')
BASELINE = BASE / 'baseline_001/source'


def make_plan(baseline=BASELINE, revised=common.ROOT):
    template = common.make_plan(baseline, revised)
    patterns = template['runs']
    runs = []

    def add(seed, scenario, revision, arm, *, selector=None):
        source_scenario = 'matched_progress' if scenario == 'matched_progress' else 'burst' if scenario == 'burst' else 'handover'
        item = deepcopy(next(row for row in patterns if row['scenario'] == source_scenario
            and row['revision'] == revision and row['arm'] == 'retain'))
        pair = f'stage6d-{scenario}-{seed}'
        item.update(index=len(runs), seed=seed, scenario=scenario, revision=revision,
            pair_id=pair, trace_id=f'{pair}-{revision}-{arm}', arm=arm,
            case='stage6d_'+scenario)
        if selector is not None:
            item.update(selector_method=selector, selector_budget=40,
                selector_seed=seed+20000, observer_revision='stage6d/v1_paid_selector_diagnostic')
        runs.append(item)

    for seed in (2026125001, 2026125002):
        revisions = ['baseline','revised']
        random.Random(seed+601).shuffle(revisions)
        for revision in revisions:
            add(seed, 'matched_progress', revision, 'retain')
    methods = ['retain','greedy','local','babirusa']
    random.Random(2026125091+601).shuffle(methods)
    for method in methods:
        add(2026125091, 'selector_diagnostic', 'revised', method, selector=method)
    add(2026125092, 'burst', 'revised', 'retain')
    template.update(schema='stage6d/runtime-and-paid-selector-plan/v1', phase='6d',
        runs=runs, run_count=len(runs), matched_pairs=2, optimizer_executed=True,
        purpose='two common-runtime engineering pairs plus separate one-block paid-selector and revised-only burst diagnostics',
        baseline_description='frozen final Stage6c proof-import/backpressure/batching runtime; full relay proofs and complete-history reads',
        primary='all nine postdecision originals per runtime arm, equal H8 and25s cutoff; other scenarios separate',
        selector_policy='one prescribed B40 invocation on public repeated RTT; best changed feasible paid candidate may be certified; not an adaptive learned gate',
        selector_forecast='unchanged uncalibrated Stage4 engineering proxy; unknown backlog reference, pinned index-mod4 domains; all external CPU charged and reported',
        stop_rule='stop at first technical failure; preserve all nine assignments without replacement or extended deadlines',
        limitations=['two runtime pairs and one selector block are engineering evidence, not population superiority',
            'selector diagnostics use independently measured public telemetry in each arm, not an identical offline snapshot',
            'selector objective is an uncalibrated engineering proxy, not a complete-path or switching-benefit predictor',
            'runtime observer is byte-identical across revisions; selector observer is a separately versioned copy',
            'burst is revised-only with no unbatched comparator; not pooled with paired runtime tests',
            'all original offers, failures, censoring and unavailable outcomes retained; no key caches, MARL or changed quorums'])
    return template


def worker_command(source, item_path, active):
    command = [sys.executable, str(Path(__file__).resolve()), '--worker',
        '--source-root', str(source), '--item', str(item_path), '--active', str(active)]
    env = dict(os.environ, PYTHONPATH=str(Path(source)/'src'), PYTHONDONTWRITEBYTECODE='1',
        OPENBLAS_NUM_THREADS='1', OMP_NUM_THREADS='1')
    return command, env


def run_worker(source, item_path, active, log_prefix):
    command, env = worker_command(source, item_path, active)
    common.write_json(Path(str(log_prefix)+'.command.json'),dict(command=command,cwd=str(source),
        environment={key:env[key] for key in ('PYTHONPATH','PYTHONDONTWRITEBYTECODE','OPENBLAS_NUM_THREADS','OMP_NUM_THREADS')}))
    with Path(str(log_prefix)+'.stdout.log').open('xb') as out, Path(str(log_prefix)+'.stderr.log').open('xb') as err:
        return subprocess.run(command,cwd=source,env=env,stdout=out,stderr=err,check=False).returncode


def worker(source, item_path, active):
    source=Path(source).resolve()
    sys.path.insert(0,str(source/'src'))
    import abobft
    from abobft.stage6.calibration_service import runtime_identity
    item=json.loads(Path(item_path).read_text())
    module=Path(abobft.__file__).resolve()
    if not module.is_relative_to(source/'src') or item['runtime_id']!=runtime_identity():
        raise RuntimeError('isolated worker source identity mismatch')
    if item['scenario']=='selector_diagnostic':
        from abobft.stage6d.service import run_selector_case
        run_case=run_selector_case
    else:
        from abobft.stage6.pilot_v2 import run_pilot_case
        run_case=run_pilot_case
    case=asyncio.run(run_case(active,item))
    common.write_json(Path(active)/'worker_receipt.json',dict(source_root=str(source),
        module_file=str(module),runtime_id=runtime_identity(),all_processes_stopped=case['all_processes_stopped'],
        completed=case['completed'],python=sys.version,executable=sys.executable,
        case_runner_module=run_case.__module__))


def execute(args, plan):
    # Explicit worker adapter only. The unchanged execution loop retains all
    # source checks, serial same-SSD execution, stopped archival and QC audits.
    previous=common.run_worker
    previous_dependencies=common.execution_dependencies
    def dependencies():
        values=list(previous_dependencies())
        from abobft.stage6d.transition_audit import audit_transition
        values[3]=audit_transition
        return tuple(values)
    try:
        common.run_worker=run_worker
        common.execution_dependencies=dependencies
        return common.execute(args,plan)
    finally:
        common.run_worker=previous
        common.execution_dependencies=previous_dependencies
        if args is not None and (args.output/'receipt.json').is_file():
            # Preserve the common loop's runtime-only receipt before adding
            # actual selector observations from this explicitly wider wrapper.
            path=args.output/'receipt.json'
            receipt=json.loads(path.read_text())
            preserved=args.output/'common_loop_receipt.json'
            if preserved.exists():
                raise RuntimeError('refuse to replace an earlier wrapper receipt')
            path.rename(preserved)
            invocations=[]
            for row in receipt['runs']:
                case_file=args.output/row['name']/'case.json'
                if case_file.is_file():
                    case=json.loads(case_file.read_text())
                    invocations.extend(a for a in case.get('selector_assessments',[]) if a.get('invoked'))
            receipt.update(schema='stage6d/runtime-selector-service-receipt/v1',
                common_loop_receipt_sha256=common.file_hash(preserved),
                optimizer_executed=any(a['method']!='retain' for a in invocations),
                paid_selector_invocations=len(invocations),
                scope='Common runtime pairs and separate one-block prescribed paid-selector diagnostic; no adaptive policy or optimizer-superiority claim')
            common.write_json(path,receipt)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--plan-only',type=Path)
    parser.add_argument('--load-plan',type=Path)
    parser.add_argument('--output',type=Path)
    parser.add_argument('--active',type=Path,default=common.ROOT/'results/stage6d_service_active_001')
    parser.add_argument('--worker',action='store_true')
    parser.add_argument('--source-root',type=Path)
    parser.add_argument('--item',type=Path)
    args=parser.parse_args()
    if args.worker:
        if args.source_root is None or args.item is None:
            parser.error('worker needs source and item')
        worker(args.source_root,args.item,args.active)
        return
    expected=make_plan()
    if args.plan_only:
        with args.plan_only.open('xb') as stream:stream.write(common.encoded(expected)+b'\n')
        return
    if args.load_plan is None or args.output is None:
        parser.error('plan-only or load-plan/output required')
    plan=json.loads(args.load_plan.read_text())
    if plan!=expected:raise SystemExit('frozen source/workload plan differs')
    execute(args,plan)

if __name__=='__main__':
    main()
