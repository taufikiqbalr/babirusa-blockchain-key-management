#!/usr/bin/env python3
"""Frozen 2x2 receipt-representation/routing experiment with a common fresh idle timer."""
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

BASE = Path('/mnt/hdd/taufik_abobft_stage6g_20261030')
BASELINE = BASE / 'baseline_001/source'
OBSERVER = 'stage6g/v1_existing_final_status_receipt_diagnostics'
NODE_MODULE = 'abobft.stage6g.node'
RELAY_SETTINGS = dict(relay_proof_on_demand=True, relay_initial_full_proof=False,
                      relay_receipt_proof_on_demand=False)
POLICIES = {
    'idle_legacy': dict(arm_idle_pending_timeout=True, active_voting_only=False, compact_receipts=False),
    'idle_compact': dict(arm_idle_pending_timeout=True, active_voting_only=False, compact_receipts=True),
    'combined_legacy': dict(arm_idle_pending_timeout=True, active_voting_only=True, compact_receipts=False),
    'combined_compact': dict(arm_idle_pending_timeout=True, active_voting_only=True, compact_receipts=True),
}


def make_plan(baseline=BASELINE, revised=common.ROOT):
    template = common.make_plan(baseline, revised)
    pattern = next(row for row in template['runs'] if row['scenario'] == 'matched_progress'
                   and row['revision'] == 'revised')
    runs = []
    for seed in (2026128001, 2026128002, 2026128003):
        arms = list(POLICIES)
        random.Random(seed + 601).shuffle(arms)
        for policy in arms:
            item = deepcopy(pattern)
            pair = f'stage6g-upstream-{seed}'
            item.update(index=len(runs), seed=seed, scenario='upstream_policy', revision='revised',
                pair_id=pair, trace_id=f'{pair}-{policy}', arm=policy, case='stage6g_upstream_policy',
                service_policy=policy, mechanism_settings={k: POLICIES[policy][k] for k in ('arm_idle_pending_timeout', 'active_voting_only')},
                compact_receipts=POLICIES[policy]['compact_receipts'],
                relay_settings=dict(RELAY_SETTINGS), committee_action='retain', observer_revision=OBSERVER)
            runs.append(item)
    template.update(schema='stage6g/receipt-factorial-plan/v1', phase='6g',
        runs=runs, run_count=len(runs), matched_pairs=0, matched_blocks=3,
        policies=deepcopy(POLICIES), reference_policy='idle_legacy', primary_alternative='idle_compact',
        same_runtime_for_all_arms=True, optimizer_executed=False, observer_revision=OBSERVER,
        purpose='Common-runtime 2x2 engineering comparison of compact receipt representation and active-only transient voting; fresh idle timer in every arm',
        baseline_description='Frozen final Stage6f 220-file source closure retained as provenance only; every live arm uses one revised source',
        primary='idle_compact versus idle_legacy: all nine primary originals, global H8 and timely counts at both endpoints',
        secondary='Compaction under active routing, routing under each representation, every tier/lifecycle and all three paired blocks retained; factorial interaction is descriptive only',
        treatment='Strict Boolean stage6f timer/routing and stage6g compact_receipts settings applied before all replicas start; identical legacy relay defaults in every arm',
        observer='Unchanged Stage6b v3 pilot, timing telemetry and finality extractor; versioned wrapper extends only existing postcutoff final-status requests',
        stop_rule='Stop after first technical failure; preserve all twelve assignments without replacement or extended deadlines',
        limitations=['three synthetic shared-host blocks are engineering evidence, not deployment capacity or optimizer superiority',
            'no key caching, verification-result cache, fitness memoization, MARL or committee replacement',
            'signature verification, quorum thresholds, certified epoch transitions and source receipt barriers unchanged',
            'active-only phase routing removes observer-only commit-assistance opportunities; this is an explicit experimental tradeoff',
            'all originals, late events, censoring, missing diagnostics and unsuccessful arms retained',
            'postcutoff unsigned diagnostics cannot establish within-window finality or causal attribution'])
    return template


def apply_policy_configs(deployment, item):
    policy, settings = item['service_policy'], item['mechanism_settings']
    if (policy not in POLICIES or settings != {k: POLICIES[policy][k] for k in ('arm_idle_pending_timeout', 'active_voting_only')}
            or any(type(v) is not bool for v in settings.values())
            or type(item.get('compact_receipts')) is not bool
            or item['compact_receipts'] != POLICIES[policy]['compact_receipts']
            or item.get('relay_settings') != RELAY_SETTINGS
            or any(type(v) is not bool for v in item.get('relay_settings', {}).values())):
        raise ValueError('service policy differs from its declared strict-boolean settings')
    if item.get('committee_action') != 'retain' or item.get('arm') != policy:
        raise ValueError('policy experiment requires the declared retained-committee arm')
    receipts = []
    for chain in deployment.chains:
        path = deployment.directory / (chain + '.config.json')
        config = json.loads(path.read_text())
        config.setdefault('stage3', {}).update(RELAY_SETTINGS)
        config['stage6f'] = dict(settings)
        config['stage6g'] = dict(compact_receipts=item['compact_receipts'])
        path.write_text(json.dumps(config, indent=2) + '\n')
        receipts.append(dict(chain=chain, path=str(path), sha256=common.file_hash(path),
            stage3_settings=dict(config['stage3']), stage6f_settings=dict(config['stage6f']),
            stage6g_settings=dict(config['stage6g'])))
    return receipts


def worker_command(source, item_path, active):
    command = [sys.executable, str(Path(__file__).resolve()), '--worker', '--source-root', str(source),
               '--item', str(item_path), '--active', str(active)]
    env = dict(os.environ, PYTHONPATH=str(Path(source) / 'src'), PYTHONDONTWRITEBYTECODE='1',
               OPENBLAS_NUM_THREADS='1', OMP_NUM_THREADS='1')
    return command, env


def run_worker(source, item_path, active, log_prefix):
    command, env = worker_command(source, item_path, active)
    common.write_json(Path(str(log_prefix) + '.command.json'), dict(command=command, cwd=str(source),
        environment={k: env[k] for k in ('PYTHONPATH', 'PYTHONDONTWRITEBYTECODE', 'OPENBLAS_NUM_THREADS', 'OMP_NUM_THREADS')}))
    with Path(str(log_prefix) + '.stdout.log').open('xb') as out, Path(str(log_prefix) + '.stderr.log').open('xb') as err:
        return subprocess.run(command, cwd=source, env=env, stdout=out, stderr=err, check=False).returncode


def worker(source, item_path, active):
    source = Path(source).resolve()
    sys.path.insert(0, str(source / 'src'))
    import abobft
    from abobft.stage6.calibration_service import runtime_identity
    from abobft.stage6.pilot_v2 import CalibrationDeployment
    from abobft.stage6g import observer
    item = json.loads(Path(item_path).read_text())
    module = Path(abobft.__file__).resolve()
    if (not module.is_relative_to(source / 'src') or item['runtime_id'] != runtime_identity()
            or observer.OBSERVER_REVISION != OBSERVER or observer.NODE_MODULE != NODE_MODULE):
        raise RuntimeError('isolated worker source or observer identity mismatch')
    if item['revision'] != 'revised' or item['scenario'] != 'upstream_policy':
        raise RuntimeError('unexpected source or scenario in the common-runtime experiment')
    settings_receipts, deployments = [], []

    class PolicyDeployment(CalibrationDeployment):
        def __init__(self, directory, *, seed, trace_id):
            super().__init__(directory, seed=seed, trace_id=trace_id)
            settings_receipts.extend(apply_policy_configs(self, item))
            deployments.append(self)

    case = asyncio.run(observer.run_diagnostic_case(active, item, deployment_class=PolicyDeployment))
    if len(deployments) != 1:
        raise RuntimeError('expected exactly one isolated deployment')
    commands = {node: list(argv) for node, argv in sorted(deployments[0].commands.items())}
    if len(commands) != 24 or any(argv[2] != NODE_MODULE for argv in commands.values()):
        raise RuntimeError('replica command provenance differs from the declared Stage6g node')
    common.write_json(Path(active) / 'worker_receipt.json', dict(source_root=str(source),
        module_file=str(module), runtime_id=runtime_identity(), all_processes_stopped=case['all_processes_stopped'],
        completed=case['completed'], python=sys.version, executable=sys.executable,
        case_runner_module=observer.run_diagnostic_case.__module__, observer_revision=OBSERVER,
        observer_sha256=common.file_hash(observer.__file__), node_module=NODE_MODULE,
        node_module_sha256=common.file_hash(source / 'src/abobft/stage6g/node.py'), node_commands=commands,
        service_policy=item['service_policy'], mechanism_settings=item['mechanism_settings'],
        relay_settings=item['relay_settings'], compact_receipts=item['compact_receipts'], deployment_configs=settings_receipts,
        committee_action='retain', optimizer_executed=False,
        deployment_injection='worker-local subclass writes explicit flags before startup; versioned observer chooses one common node'))


def execute(args, plan):
    previous = common.run_worker
    try:
        common.run_worker = run_worker
        return common.execute(args, plan)
    finally:
        common.run_worker = previous
        path = args.output / 'receipt.json'
        if path.is_file():
            receipt = json.loads(path.read_text())
            preserved = args.output / 'common_loop_receipt.json'
            if preserved.exists():
                raise RuntimeError('refuse to overwrite an earlier wrapper receipt')
            path.rename(preserved)
            receipt.update(schema='stage6g/receipt-factorial-receipt/v1',
                common_loop_receipt_sha256=common.file_hash(preserved), same_runtime_for_all_arms=True,
                optimizer_executed=False, primary_reference='idle_legacy', primary_alternative='idle_compact',
                scope='Common-runtime 2x2 compact receipt/routing comparison; no optimizer superiority claim')
            common.write_json(path, receipt)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--plan-only', type=Path)
    parser.add_argument('--load-plan', type=Path)
    parser.add_argument('--output', type=Path)
    parser.add_argument('--active', type=Path, default=common.ROOT / 'results/stage6g_service_active_001')
    parser.add_argument('--worker', action='store_true')
    parser.add_argument('--source-root', type=Path)
    parser.add_argument('--item', type=Path)
    args = parser.parse_args()
    if args.worker:
        if args.source_root is None or args.item is None:
            parser.error('worker needs source and item')
        worker(args.source_root, args.item, args.active)
        return
    expected = make_plan()
    if args.plan_only:
        with args.plan_only.open('xb') as stream:
            stream.write(common.encoded(expected) + b'\n')
        return
    if args.load_plan is None or args.output is None:
        parser.error('plan-only or load-plan/output required')
    plan = json.loads(args.load_plan.read_text())
    if plan != expected:
        raise SystemExit('frozen source/workload plan differs')
    execute(args, plan)


if __name__ == '__main__':
    main()
