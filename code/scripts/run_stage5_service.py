#!/usr/bin/env python3
"""Execute one frozen, sequential actual-process DEVELOPMENT service screen."""
from __future__ import annotations

import argparse
import asyncio
from hashlib import sha256
import json
from pathlib import Path
import random
import shutil
import time

from abobft.common import canonical, digest
from abobft.stage5.audit import audit_case
from abobft.stage5.service import archive_closed_case, run_service_case, trace_plan


ROOT = Path(__file__).resolve().parents[1]


def source_inventory():
    paths = [ROOT/'pyproject.toml']
    for folder in ('src', 'tests', 'scripts'):
        paths.extend((ROOT/folder).rglob('*.py'))
    return {str(path.relative_to(ROOT)): sha256(path.read_bytes()).hexdigest() for path in sorted(paths)}


def make_plan():
    arms = [(policy, method) for policy in ('continuity', 'drain_before_prepare')
            for method in ('retain', 'greedy', 'local', 'babirusa')]
    random.Random(2026110299).shuffle(arms)
    rows = []
    for seed in (2026110201, 2026110202):
        for case in ('stable', 'hierarchical_disruption'):
            shift = 2*(len(rows)//8)
            order = arms[shift:]+arms[:shift]
            for policy, method in order:
                rows.append(dict(index=len(rows), seed=seed, case=case, method=method,
                    reference_policy=policy, trace_plan=trace_plan(seed, case)))
    return dict(schema='stage5/service-development-plan/v1', runs=rows,
        independent_seeds=2, cases=2, arms=8, run_count=len(rows),
        source_policy='execute sequentially on the same SSD; archive closed evidence to HDD with byte verification',
        order='predeclared shuffled arm order; cyclic shift by two positions per seed/case block',
        primary_endpoint='global observed timely fraction among all three offered originals, deadline 2500 ms',
        expansion_gate=dict(minimum_disruption_mean_fraction_advantage=.10,
            comparators=['greedy','local'], policy='continuity',
            positive_in_every_development_seed=True,
            maximum_stable_mean_fraction_loss=.05,
            no_lower_mean_global_observation_fraction_at_drain=True,
            all_runs_audited_and_full_windows=True),
        limitations=['Development screen only; two seeds and three operations/run cannot establish general superiority',
            'Same PBFT-inspired engine in all arms; transition admission policy is not another BFT protocol',
            'Faults affect replica transport; external management/observer probes bypass transport omissions',
            'Actual real-time dispatch jitter is logged; shared relative traces do not imply identical realized events',
            'No large-shard, mobility-trace, sustained-load or faithful external BFT engine evidence'],
        immutable_negative_outcomes=True)


async def execute(args, plan):
    args.output.mkdir(parents=True, exist_ok=False)
    (args.output/'plan.json').write_bytes(canonical(plan)+b'\n')
    manifest = source_inventory()
    (args.output/'source_manifest.json').write_bytes(canonical(manifest)+b'\n')
    for name in manifest:
        target = args.output/'source_snapshot'/name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(ROOT/name, target)
    args.active.mkdir(parents=True, exist_ok=True)
    receipts = []
    started = time.time()
    for item in plan['runs']:
        if source_inventory() != manifest:
            raise RuntimeError('executed sources changed; retain development evidence and do not continue')
        name = f"{item['index']:03d}_{item['seed']}_{item['case']}_{item['reference_policy']}_{item['method']}"
        active = args.active/name
        archived = args.output/name
        if active.exists() or archived.exists():
            raise FileExistsError(name)
        print(json.dumps(dict(event='start', index=item['index'], total=plan['run_count'], name=name)), flush=True)
        result = await run_service_case(active, seed=item['seed'], case=item['case'],
            method=item['method'], reference_policy=item['reference_policy'])
        if not result['all_processes_stopped']:
            raise RuntimeError('live processes remain; keep active SSD evidence in place, do not archive or start another case')
        archive = archive_closed_case(active, archived)
        # A saved-prefix audit accepts unfinished work but never forged polls.
        try:
            audit = audit_case(result, archived)
            (archived/'audit.json').write_bytes(canonical(audit)+b'\n')
            audit_error = None
        except Exception as exc:
            audit, audit_error = None, f'{type(exc).__name__}: {exc}'
            (archived/'audit_failure.json').write_bytes(canonical(dict(error=audit_error))+b'\n')
        row = dict(index=item['index'], name=name, seed=item['seed'], case=item['case'],
            reference_policy=item['reference_policy'], method=item['method'],
            trace_id=result['trace_id'], completed=result['completed'],
            audit_passed=audit is not None, audit_error=audit_error, archive=archive,
            case_sha256=sha256((archived/'case.json').read_bytes()).hexdigest())
        receipts.append(row)
        (args.output/'progress.json').write_bytes(canonical(dict(runs=receipts, total=plan['run_count']))+b'\n')
        global_ = None if result['metrics'] is None else result['metrics']['tiers']['global']
        print(json.dumps(dict(event='finished', **row, global_endpoint=global_)), flush=True)
        if audit is None or not result['completed']:
            # Do not rerun an unfavorable or broken cell and silently replace it.
            # Stop expansion, retain its assigned row and all raw files.
            break
    stable = source_inventory() == manifest
    receipt = dict(schema='stage5/service-development-receipt/v1', runs=receipts,
        declared_runs=plan['run_count'], completed_declared_matrix=len(receipts)==plan['run_count'],
        all_windows_complete=all(row['completed'] for row in receipts),
        all_prefix_audits_passed=all(row['audit_passed'] for row in receipts),
        sources_unchanged=stable, source_manifest_digest=digest(manifest),
        elapsed_seconds=time.time()-started, superiority_claim=False)
    (args.output/'receipt.json').write_bytes(canonical(receipt)+b'\n')
    print(json.dumps(receipt), flush=True)
    if not stable or not receipt['completed_declared_matrix']:
        raise SystemExit(1)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--plan-only', type=Path)
    parser.add_argument('--load-plan', type=Path)
    parser.add_argument('--output', type=Path)
    parser.add_argument('--active', type=Path, default=ROOT/'results'/'stage5_active')
    args=parser.parse_args()
    plan=json.loads(args.load_plan.read_text()) if args.load_plan else make_plan()
    if args.plan_only:
        with args.plan_only.open('xb') as stream:
            stream.write(canonical(plan)+b'\n')
        print(json.dumps(dict(plan=str(args.plan_only), runs=plan['run_count'])))
        return
    if args.output is None:
        parser.error('--output is required')
    if len(plan['runs']) != plan['run_count']:
        parser.error('invalid plan run count')
    asyncio.run(execute(args, plan))


if __name__=='__main__':
    main()
